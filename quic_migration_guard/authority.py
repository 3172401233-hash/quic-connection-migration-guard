from __future__ import annotations

import threading
from collections import OrderedDict, deque
from dataclasses import dataclass, field
from typing import Any

from .flow import FlowController
from .metrics import ThreadSafeCounters
from .model import (
    AckInfo,
    Datagram,
    GenerationTuple,
    MigrationConfirmation,
    MigrationRequest,
    PathInfo,
    PathState,
    StreamFrame,
    WindowCredit,
)
from .reassembly import StreamReassembler
from .reliability import ReliabilityLedger


@dataclass(slots=True)
class HandleResult:
    accepted: bool
    reason: str
    datagram_id: str
    outbound: list[Datagram] = field(default_factory=list)
    events: list[str] = field(default_factory=list)
    mutated: bool = True


class IdempotencyCache:
    def __init__(self, max_entries: int = 100_000) -> None:
        self.max_entries = max_entries
        self._seen: OrderedDict[str, None] = OrderedDict()
        self._lock = threading.RLock()

    def seen_or_add(self, key: str) -> bool:
        with self._lock:
            if key in self._seen:
                self._seen.move_to_end(key)
                return True
            self._seen[key] = None
            if len(self._seen) > self.max_entries:
                self._seen.popitem(last=False)
            return False

    def checkpoint(self) -> list[str]:
        with self._lock:
            return list(self._seen.keys())

    @classmethod
    def restore(cls, keys: list[str], max_entries: int = 100_000) -> "IdempotencyCache":
        cache = cls(max_entries=max_entries)
        for key in keys[-max_entries:]:
            cache._seen[key] = None
        return cache


class ExactlyOnceCommitLog:
    def __init__(self) -> None:
        self._keys: set[str] = set()
        self.commits: list[dict[str, Any]] = []
        self._lock = threading.RLock()

    def commit(self, key: str, record: dict[str, Any]) -> bool:
        with self._lock:
            if key in self._keys:
                return False
            self._keys.add(key)
            self.commits.append({"key": key, **record})
            return True

    def count(self) -> int:
        with self._lock:
            return len(self.commits)

    def checkpoint(self) -> list[dict[str, Any]]:
        with self._lock:
            return list(self.commits)

    @classmethod
    def restore(cls, commits: list[dict[str, Any]]) -> "ExactlyOnceCommitLog":
        log = cls()
        for item in commits:
            key = item["key"]
            log._keys.add(key)
            log.commits.append(item)
        return log


@dataclass(slots=True)
class ProductionStream:
    stream_id: int
    total_bytes: int
    chunk_size: int
    next_offset: int = 0
    sequence: int = 0
    started_at: float = 0.0
    sent_bytes: int = 0
    finished: bool = False


def deterministic_payload(stream_id: int, offset: int, length: int) -> bytes:
    return bytes(((stream_id * 31 + offset + index * 17) & 0xFF) for index in range(length))


class ConnectionAuthority:
    def __init__(
        self,
        connection_id: str = "quic-conn-76301",
        *,
        now: float = 0.0,
        server_epoch: int = 0,
        leader_worker_id: str = "worker-0",
        initial_window_bytes: int = 262_144,
        rto_s: float = 0.08,
        path_failure_threshold: int = 3,
    ) -> None:
        self.connection_id = connection_id
        self.server_epoch = server_epoch
        self.leader_worker_id = leader_worker_id
        self.rto_s = rto_s
        self.path_failure_threshold = path_failure_threshold

        self.authority_generation = 0
        self.cid_generation = 0
        self.migration_seq = 0
        self.key_generation = 0
        self.key_phase = 0
        self.active_path_id = "path-0"
        self.pending_migration_id: str | None = None
        self.pending_path_id: str | None = None
        self.worker_epochs: dict[str, int] = {}

        self.paths: dict[str, PathInfo] = {}
        self.paths["path-0"] = PathInfo(
            path_id="path-0",
            endpoint="10.20.0.1:443",
            state=PathState.ACTIVE,
            created_at=now,
            last_activity_at=now,
            rtt_s=0.02,
        )

        self.flow = FlowController(initial_window_bytes=initial_window_bytes)
        self.reliability = ReliabilityLedger()
        self.receivers: dict[int, StreamReassembler] = {}
        self.commit_log = ExactlyOnceCommitLog()
        self.idempotency = IdempotencyCache()
        self.counters = ThreadSafeCounters()
        self.production_streams: dict[int, ProductionStream] = {}
        self.migration_records: dict[str, dict[str, Any]] = {}
        self.recovery_events: list[dict[str, Any]] = []
        self.audit: deque[dict[str, Any]] = deque(maxlen=4000)
        self._id_sequence = 0
        self._lock = threading.RLock()

    @property
    def generation(self) -> GenerationTuple:
        return GenerationTuple(
            authority_generation=self.authority_generation,
            cid_generation=self.cid_generation,
            migration_seq=self.migration_seq,
            key_generation=self.key_generation,
        )

    def next_id(self, prefix: str) -> str:
        self._id_sequence += 1
        return f"{prefix}-{self.connection_id}-{self._id_sequence:08d}"

    def note_worker_epoch(self, worker_id: str, epoch: int) -> None:
        with self._lock:
            self.worker_epochs[worker_id] = max(self.worker_epochs.get(worker_id, 0), epoch)

    def audit_event(self, name: str, now: float, **details: Any) -> None:
        self.audit.append({"at": now, "event": name, **details})
        self.counters.increment(f"event_{name}")

    def handle_datagram(
        self,
        datagram: Datagram,
        *,
        now: float,
        worker_id: str | None = None,
        server_epoch: int | None = None,
    ) -> HandleResult:
        with self._lock:
            if datagram.connection_id != self.connection_id:
                return HandleResult(False, "unknown_connection", datagram.datagram_id)

            if worker_id is not None and server_epoch is not None:
                known_worker_epoch = self.worker_epochs.get(worker_id, 0)
                if server_epoch < known_worker_epoch:
                    self.counters.increment("fenced_worker_datagrams")
                    self.audit_event(
                        "fenced_worker_datagram",
                        now,
                        datagram_id=datagram.datagram_id,
                        worker_id=worker_id,
                        reported_epoch=server_epoch,
                        current_epoch=known_worker_epoch,
                    )
                    return HandleResult(
                        False,
                        "fenced_server_epoch",
                        datagram.datagram_id,
                        mutated=False,
                    )
                if server_epoch > known_worker_epoch:
                    self.worker_epochs[worker_id] = server_epoch

            if self.idempotency.seen_or_add(datagram.datagram_id):
                self.counters.increment("duplicate_datagrams")
                return HandleResult(True, "duplicate_datagram", datagram.datagram_id, mutated=False)

            if worker_id is not None:
                datagram.ingress_worker_id = worker_id
            if server_epoch is not None:
                datagram.server_epoch = server_epoch

            if datagram.kind == "migration_request" and datagram.migration is not None:
                return self._handle_migration_request(datagram.migration, now=now)
            if datagram.kind == "migration_confirmation" and datagram.confirmation is not None:
                return self._handle_confirmation(datagram.confirmation, now=now)
            if datagram.kind == "ack" and datagram.ack is not None:
                return self._handle_ack(datagram.ack, now=now)
            if datagram.kind == "window_credit" and datagram.credit is not None:
                accepted, reason = self.flow.accept_credit(datagram.credit, self.generation)
                self.counters.increment(f"credit_{reason}")
                self.audit_event("window_credit", now, accepted=accepted, reason=reason, credit_id=datagram.credit.credit_id)
                return HandleResult(accepted, reason, datagram.datagram_id)
            if datagram.kind == "data":
                return self._handle_inbound_frames(datagram, now=now)

            self.counters.increment("unknown_datagram_kinds")
            return HandleResult(False, f"unknown_kind:{datagram.kind}", datagram.datagram_id)

    def _handle_migration_request(self, request: MigrationRequest, *, now: float) -> HandleResult:
        existing = self.migration_records.get(request.migration_id)
        if existing is not None:
            challenge = self._build_migration_challenge(request, now=now, challenge_nonce=request.nonce)
            self.counters.increment("migration_request_replays")
            return HandleResult(True, "migration_request_replayed", request.migration_id, [challenge])

        if request.migration_seq < self.migration_seq or (
            request.migration_seq == self.migration_seq
            and request.authority_generation <= self.authority_generation
        ):
            self.counters.increment("stale_migration_requests")
            self.audit_event(
                "stale_migration_request",
                now,
                migration_id=request.migration_id,
                seq=request.migration_seq,
                current_seq=self.migration_seq,
                to_path=request.to_path,
            )
            return HandleResult(False, "stale_migration_generation", request.migration_id)

        if self.pending_path_id is not None and self.pending_path_id != request.to_path:
            previous = self.paths.get(self.pending_path_id)
            if previous is not None and previous.state == PathState.MIGRATING:
                previous.state = PathState.SUPERSEDED
                previous.last_activity_at = now
                self.audit_event("migration_superseded", now, path_id=previous.path_id)

        target = self.paths.get(request.to_path)
        if target is None:
            target = PathInfo(
                path_id=request.to_path,
                endpoint=f"mobile-{request.to_path}:443",
                state=PathState.MIGRATING,
                created_at=now,
                last_activity_at=now,
            )
            self.paths[request.to_path] = target

        target.state = PathState.MIGRATING
        target.last_activity_at = now
        target.migration_seq = request.migration_seq
        target.cid_generation = request.cid_generation
        target.key_generation = request.key_generation
        target.nonce = request.nonce
        target.challenge_id = self.next_id("challenge")

        self.authority_generation = request.authority_generation
        self.cid_generation = request.cid_generation
        self.migration_seq = request.migration_seq
        self.key_generation = request.key_generation
        self.key_phase = request.key_phase
        self.pending_migration_id = request.migration_id
        self.pending_path_id = request.to_path
        self.migration_records[request.migration_id] = {
            "migration_id": request.migration_id,
            "from_path": request.from_path,
            "to_path": request.to_path,
            "seq": request.migration_seq,
            "nonce": request.nonce,
            "requested_at": request.requested_at,
            "status": "challenge_sent",
        }
        self.counters.increment("migration_started")
        self.audit_event(
            "migration_started",
            now,
            migration_id=request.migration_id,
            seq=request.migration_seq,
            to_path=request.to_path,
            key_generation=request.key_generation,
        )
        challenge = self._build_migration_challenge(request, now=now, challenge_nonce=request.nonce)
        return HandleResult(True, "migration_started", request.migration_id, [challenge])

    def _build_migration_challenge(
        self,
        request: MigrationRequest,
        *,
        now: float,
        challenge_nonce: str,
    ) -> Datagram:
        return self._make_datagram(
            "migration_challenge",
            now=now,
            path_id=request.to_path,
            challenge_nonce=challenge_nonce,
            migration=request,
            generation=self.generation,
        )

    def _handle_confirmation(self, confirmation: MigrationConfirmation, *, now: float) -> HandleResult:
        record = self.migration_records.get(confirmation.migration_id)
        target = self.paths.get(confirmation.path_id)
        if (
            record is None
            or confirmation.migration_id != self.pending_migration_id
            or confirmation.generation != self.generation
            or target is None
            or target.nonce != confirmation.nonce
        ):
            self.counters.increment("stale_migration_confirmations")
            self.audit_event(
                "stale_migration_confirmation",
                now,
                migration_id=confirmation.migration_id,
                seq=confirmation.migration_seq,
                current_seq=self.migration_seq,
                path_id=confirmation.path_id,
            )
            return HandleResult(False, "stale_migration_confirmation", confirmation.migration_id)

        previous_active = self.paths.get(self.active_path_id)
        if previous_active is not None and previous_active.path_id != target.path_id:
            previous_active.state = PathState.RETIRED
            previous_active.last_activity_at = now

        target.state = PathState.ACTIVE
        target.validated_at = now
        target.last_activity_at = now
        self.active_path_id = target.path_id
        self.pending_migration_id = None
        self.pending_path_id = None
        record["status"] = "activated"
        record["activated_at"] = now
        self.recovery_events.append(
            {
                "at": now,
                "migration_id": confirmation.migration_id,
                "seq": confirmation.migration_seq,
                "path_id": target.path_id,
                "generation": self.authority_generation,
            }
        )
        self.counters.increment("migration_activated")
        self.audit_event(
            "migration_activated",
            now,
            migration_id=confirmation.migration_id,
            path_id=target.path_id,
            seq=confirmation.migration_seq,
        )
        return HandleResult(True, "migration_activated", confirmation.migration_id)

    def _handle_ack(self, ack: AckInfo, *, now: float) -> HandleResult:
        acknowledged = self.reliability.acknowledge(ack.frame_ids, now)
        self.counters.increment("ack_frames", acknowledged)
        path = self.paths.get(ack.path_id)
        if path is not None:
            path.last_activity_at = now

        credit_reason = "no_credit"
        if ack.credit is not None:
            accepted, credit_reason = self.flow.accept_credit(ack.credit, self.generation)
            self.counters.increment(f"credit_{credit_reason}")
            self.audit_event(
                "ack_credit",
                now,
                accepted=accepted,
                reason=credit_reason,
                ack_id=ack.ack_id,
                credit_id=ack.credit.credit_id,
            )

        outbound: list[Datagram] = []
        for record in self.reliability.fast_retransmit_candidates(
            now, min_acked_successors=2, grace_s=0.010
        ):
            datagram = self._retransmit_record(record.frame_id, now=now, reason="fast_gap_ack")
            if datagram is not None:
                outbound.append(datagram)

        self.counters.increment("acks_processed")
        return HandleResult(True, f"ack_processed:{credit_reason}", ack.ack_id, outbound)

    def _handle_inbound_frames(self, datagram: Datagram, *, now: float) -> HandleResult:
        delivered_keys: list[str] = []
        for frame in datagram.frames:
            reassembler = self.receivers.get(frame.stream_id)
            if reassembler is None:
                reassembler = StreamReassembler(frame.stream_id)
                self.receivers[frame.stream_id] = reassembler
            result = reassembler.accept(frame, now)
            self.counters.increment(f"inbound_{result.status.value}")
            for delivered in result.delivered:
                key = f"{self.connection_id}:{frame.authority_generation}:{delivered.stream_id}:{delivered.offset}"
                committed = self.commit_log.commit(
                    key,
                    {
                        "frame_id": delivered.frame_id,
                        "stream_id": delivered.stream_id,
                        "offset": delivered.offset,
                        "length": len(delivered.payload),
                        "at": now,
                        "worker_id": datagram.ingress_worker_id,
                    },
                )
                if committed:
                    delivered_keys.append(key)

        ack = AckInfo(
            ack_id=self.next_id("ack"),
            path_id=datagram.source_path,
            authority_generation=self.generation.authority_generation,
            cid_generation=self.generation.cid_generation,
            migration_seq=self.generation.migration_seq,
            key_generation=self.generation.key_generation,
            frame_ids=tuple(frame.frame_id for frame in datagram.frames),
        )
        response = self._make_datagram(
            "ack",
            now=now,
            path_id=datagram.source_path,
            ack=ack,
            generation=self.generation,
        )
        return HandleResult(True, f"frames_processed:{len(delivered_keys)}", datagram.datagram_id, [response])

    def start_stream(self, stream_id: int, total_bytes: int, chunk_size: int, *, now: float) -> ProductionStream:
        with self._lock:
            stream = ProductionStream(
                stream_id=stream_id,
                total_bytes=total_bytes,
                chunk_size=chunk_size,
                started_at=now,
            )
            self.production_streams[stream_id] = stream
            self.flow.stream(stream_id)
            return stream

    def produce_due(self, now: float, max_frames: int = 1) -> list[Datagram]:
        outbound: list[Datagram] = []
        with self._lock:
            for stream in self.production_streams.values():
                sent_this_call = 0
                while not stream.finished and sent_this_call < max_frames:
                    offset = stream.next_offset
                    length = min(stream.chunk_size, stream.total_bytes - offset)
                    if length <= 0:
                        stream.finished = True
                        break
                    if not self.flow.can_send_frame(stream.stream_id, offset, length):
                        break
                    payload = deterministic_payload(stream.stream_id, offset, length)
                    frame_id = f"{self.connection_id}:s{stream.stream_id}:o{offset}"
                    frame = StreamFrame(
                        stream_id=stream.stream_id,
                        offset=offset,
                        payload=payload,
                        frame_id=frame_id,
                        sequence=stream.sequence,
                        first_sent_at=now,
                        authority_generation=self.authority_generation,
                        cid_generation=self.cid_generation,
                        migration_seq=self.migration_seq,
                        key_generation=self.key_generation,
                        path_id=self.active_path_id,
                        key_phase=self.key_phase,
                    )
                    datagram_id = self.next_id("data")
                    self.reliability.register_new(frame, now=now, datagram_id=datagram_id)
                    datagram = self._make_datagram(
                        "data",
                        now=now,
                        path_id=self.active_path_id,
                        frames=[frame],
                        generation=self.generation,
                        datagram_id=datagram_id,
                    )
                    path = self.paths[self.active_path_id]
                    path.bytes_sent += length
                    path.last_activity_at = now
                    self.flow.record_sent(stream.stream_id, length)
                    stream.next_offset += length
                    stream.sent_bytes += length
                    stream.sequence += 1
                    sent_this_call += 1
                    outbound.append(datagram)
                    if stream.sent_bytes >= stream.total_bytes:
                        stream.finished = True
            return outbound

    def tick(self, now: float) -> list[Datagram]:
        outbound: list[Datagram] = []
        with self._lock:
            for record in self.reliability.due_for_retransmission(now, self.rto_s):
                datagram = self._retransmit_record(record.frame_id, now=now, reason="rto")
                if datagram is not None:
                    outbound.append(datagram)
            return outbound

    def _retransmit_record(self, frame_id: str, *, now: float, reason: str) -> Datagram | None:
        record = self.reliability.frames.get(frame_id)
        if record is None or record.status != "outstanding":
            return None
        path_id = self.select_retransmit_path()
        datagram_id = self.next_id("retx")
        transmission = self.reliability.record_retransmission(
            frame_id,
            now=now,
            path_id=path_id,
            authority_generation=self.authority_generation,
            cid_generation=self.cid_generation,
            migration_seq=self.migration_seq,
            key_generation=self.key_generation,
            key_phase=self.key_phase,
            datagram_id=datagram_id,
        )
        if transmission is None:
            return None
        frame = StreamFrame(
            stream_id=record.stream_id,
            offset=record.offset,
            payload=record.payload,
            frame_id=record.frame_id,
            sequence=-1,
            first_sent_at=record.first_sent_at,
            authority_generation=self.authority_generation,
            cid_generation=self.cid_generation,
            migration_seq=self.migration_seq,
            key_generation=self.key_generation,
            path_id=path_id,
            key_phase=self.key_phase,
            packet_id=transmission.packet_id,
            attempt=transmission.attempt,
        )
        datagram = self._make_datagram(
            "data",
            now=now,
            path_id=path_id,
            frames=[frame],
            generation=self.generation,
            datagram_id=datagram_id,
        )
        path = self.paths.get(path_id)
        if path is not None:
            path.retransmissions += 1
            path.bytes_sent += len(record.payload)
            path.last_activity_at = now
        self.counters.increment(f"retransmission_{reason}")
        self.audit_event(
            f"retransmission_{reason}",
            now,
            frame_id=frame_id,
            attempt=transmission.attempt,
            path_id=path_id,
            key_generation=self.key_generation,
        )
        return datagram

    def select_retransmit_path(self) -> str:
        active = self.paths.get(self.active_path_id)
        if active is not None and active.state in (PathState.ACTIVE, PathState.VALIDATED):
            return active.path_id
        for path in self.paths.values():
            if path.state in (PathState.ACTIVE, PathState.VALIDATED):
                return path.path_id
        return self.active_path_id

    def note_path_timeout(self, path_id: str, now: float) -> PathInfo | None:
        with self._lock:
            path = self.paths.get(path_id)
            if path is None:
                return None
            path.failure_count += 1
            path.last_failure_at = now
            if path.failure_count >= self.path_failure_threshold and path.state != PathState.FAILED:
                self.mark_path_failed(path_id, now, reason="consecutive_timeouts")
            return path

    def mark_path_failed(self, path_id: str, now: float, *, reason: str = "blackhole") -> PathInfo | None:
        with self._lock:
            path = self.paths.get(path_id)
            if path is None or path.state == PathState.FAILED:
                return path
            path.state = PathState.FAILED
            path.failed_at = now
            path.last_failure_at = now
            self.counters.increment("paths_failed")
            self.audit_event("path_failed", now, path_id=path_id, reason=reason)
            if self.active_path_id == path_id:
                candidate = self.select_retransmit_path()
                if candidate != path_id:
                    self.active_path_id = candidate
            return path

    def _make_datagram(
        self,
        kind: str,
        *,
        now: float,
        path_id: str,
        frames: list[StreamFrame] | None = None,
        ack: AckInfo | None = None,
        credit: WindowCredit | None = None,
        migration: MigrationRequest | None = None,
        confirmation: MigrationConfirmation | None = None,
        challenge_nonce: str | None = None,
        generation: GenerationTuple | None = None,
        datagram_id: str | None = None,
    ) -> Datagram:
        generation = generation or self.generation
        return Datagram(
            datagram_id=datagram_id or self.next_id(f"dg-{kind}"),
            connection_id=self.connection_id,
            kind=kind,
            created_at=now,
            source_path=path_id,
            authority_generation=generation.authority_generation,
            cid_generation=generation.cid_generation,
            migration_seq=generation.migration_seq,
            key_generation=generation.key_generation,
            key_phase=self.key_phase,
            server_epoch=self.server_epoch,
            frames=frames or [],
            ack=ack,
            credit=credit,
            migration=migration,
            confirmation=confirmation,
            challenge_nonce=challenge_nonce,
        )

    def buffer_snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "reliability": self.reliability.snapshot(),
                "flow": self.flow.snapshot(),
                "receivers": {
                    str(stream_id): reassembler.snapshot()
                    for stream_id, reassembler in self.receivers.items()
                },
                "commit_log": self.commit_log.count(),
                "paths": {path_id: path.to_checkpoint() for path_id, path in self.paths.items()},
            }

    def checkpoint(self) -> dict[str, Any]:
        with self._lock:
            return {
                "connection_id": self.connection_id,
                "server_epoch": self.server_epoch,
                "leader_worker_id": self.leader_worker_id,
                "rto_s": self.rto_s,
                "path_failure_threshold": self.path_failure_threshold,
                "checkpoint_at": max((event["at"] for event in self.recovery_events), default=0.0),
                "authority_generation": self.authority_generation,
                "cid_generation": self.cid_generation,
                "migration_seq": self.migration_seq,
                "key_generation": self.key_generation,
                "key_phase": self.key_phase,
                "active_path_id": self.active_path_id,
                "pending_migration_id": self.pending_migration_id,
                "pending_path_id": self.pending_path_id,
                "id_sequence": self._id_sequence,
                "worker_epochs": dict(self.worker_epochs),
                "paths": {path_id: path.to_checkpoint() for path_id, path in self.paths.items()},
                "flow": self.flow.checkpoint(),
                "reliability": self.reliability.checkpoint(),
                "idempotency_keys": self.idempotency.checkpoint(),
                "commit_log": self.commit_log.checkpoint(),
                "production_streams": {
                    str(stream_id): {
                        "stream_id": stream.stream_id,
                        "total_bytes": stream.total_bytes,
                        "chunk_size": stream.chunk_size,
                        "next_offset": stream.next_offset,
                        "sequence": stream.sequence,
                        "started_at": stream.started_at,
                        "sent_bytes": stream.sent_bytes,
                        "finished": stream.finished,
                    }
                    for stream_id, stream in self.production_streams.items()
                },
                "migration_records": self.migration_records,
                "recovery_events": self.recovery_events,
                "counters": self.counters.snapshot(),
            }

    @classmethod
    def restore(cls, data: dict[str, Any]) -> "ConnectionAuthority":
        authority = cls(
            connection_id=data["connection_id"],
            now=float(data.get("checkpoint_at", 0.0)),
            server_epoch=int(data.get("server_epoch", 0)),
            leader_worker_id=str(data.get("leader_worker_id", "worker-0")),
            rto_s=float(data.get("rto_s", 0.08)),
            path_failure_threshold=int(data.get("path_failure_threshold", 3)),
        )
        authority.authority_generation = int(data.get("authority_generation", 0))
        authority.cid_generation = int(data.get("cid_generation", 0))
        authority.migration_seq = int(data.get("migration_seq", 0))
        authority.key_generation = int(data.get("key_generation", 0))
        authority.key_phase = int(data.get("key_phase", 0))
        authority.active_path_id = data.get("active_path_id", "path-0")
        authority.pending_migration_id = data.get("pending_migration_id")
        authority.pending_path_id = data.get("pending_path_id")
        authority._id_sequence = int(data.get("id_sequence", 0))
        authority.worker_epochs = dict(data.get("worker_epochs", {}))
        authority.paths = {
            path_id: PathInfo.from_checkpoint(item)
            for path_id, item in data.get("paths", {}).items()
        }
        authority.flow = FlowController.restore(data.get("flow", {}))
        authority.reliability = ReliabilityLedger.restore(data.get("reliability", {}))
        authority.idempotency = IdempotencyCache.restore(data.get("idempotency_keys", []))
        authority.commit_log = ExactlyOnceCommitLog.restore(data.get("commit_log", []))
        authority.production_streams = {
            int(stream_id): ProductionStream(
                stream_id=int(item["stream_id"]),
                total_bytes=int(item["total_bytes"]),
                chunk_size=int(item["chunk_size"]),
                next_offset=int(item.get("next_offset", 0)),
                sequence=int(item.get("sequence", 0)),
                started_at=float(item.get("started_at", 0.0)),
                sent_bytes=int(item.get("sent_bytes", 0)),
                finished=bool(item.get("finished", False)),
            )
            for stream_id, item in data.get("production_streams", {}).items()
        }
        authority.migration_records = dict(data.get("migration_records", {}))
        authority.recovery_events = list(data.get("recovery_events", []))
        authority.counters.add(data.get("counters", {}))
        return authority
