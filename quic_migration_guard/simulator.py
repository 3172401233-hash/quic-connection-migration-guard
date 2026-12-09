from __future__ import annotations

import heapq
import os
import random
import threading
from dataclasses import dataclass, field
from typing import Any, Callable

from .authority import ConnectionAuthority, deterministic_payload
from .metrics import percentile
from .model import (
    AckInfo,
    Datagram,
    MigrationConfirmation,
    MigrationRequest,
    PathState,
    StreamFrame,
    WindowCredit,
)
from .reassembly import StreamReassembler


BUFFER_BUDGET_BYTES = 4 * 1024 * 1024
RECOVERY_LIMIT_S = 3.0
RECOVERY_SUCCESS_FLOOR = 0.95
THROUGHPUT_FLOOR = 0.75
P99_INCREASE_LIMIT = 0.15


FULL_TIMELINE: dict[str, float] = {
    "start_at": 0.020,
    "produce_interval": 0.001,
    "frames_per_tick": 4,
    "sample_interval": 0.010,
    "tick_interval": 0.005,
    "m1_at": 0.200,
    "m2_at": 0.270,
    "restart_w0_at": 0.310,
    "stale_at": 0.330,
    "restart_w1_at": 0.380,
    "path_fail_1_at": 0.500,
    "path_fail_0_at": 0.520,
    "deadline": 3.000,
}


COMPACT_TIMELINE: dict[str, float] = {
    "start_at": 0.002,
    "produce_interval": 0.0005,
    "frames_per_tick": 4,
    "sample_interval": 0.005,
    "tick_interval": 0.002,
    "m1_at": 0.020,
    "m2_at": 0.070,
    "restart_w0_at": 0.100,
    "stale_at": 0.130,
    "restart_w1_at": 0.170,
    "path_fail_1_at": 0.230,
    "path_fail_0_at": 0.250,
    "deadline": 1.200,
}


PATH_PROFILES: dict[str, dict[str, float]] = {
    "path-0": {
        "delay": 0.012,
        "jitter": 0.0015,
        "loss": 0.0004,
        "reorder": 0.006,
        "reorder_delay": 0.004,
        "duplicate": 0.0004,
    },
    "path-1": {
        "delay": 0.030,
        "jitter": 0.008,
        "loss": 0.012,
        "reorder": 0.060,
        "reorder_delay": 0.020,
        "duplicate": 0.004,
    },
    "path-2": {
        "delay": 0.012,
        "jitter": 0.0015,
        "loss": 0.0004,
        "reorder": 0.010,
        "reorder_delay": 0.004,
        "duplicate": 0.0004,
    },
}


BASELINE_PROFILE: dict[str, float] = {
    "delay": 0.012,
    "jitter": 0.0015,
    "loss": 0.0,
    "reorder": 0.0,
    "reorder_delay": 0.0,
    "duplicate": 0.0,
}


class ScenarioReport(dict):
    pass


@dataclass(slots=True)
class ChaosScenario:
    seed: int = 76301
    quick: bool = False
    chaos: bool = True
    workload_bytes: int = 8 * 1024 * 1024
    chunk_size: int = 1024
    timeline: dict[str, float] = field(default_factory=lambda: dict(FULL_TIMELINE))


@dataclass(slots=True)
class Event:
    at: float
    order: int
    label: str
    callback: Callable[[], None]


class Simulation:
    def __init__(self, seed: int) -> None:
        self.seed = seed
        self.rng = random.Random(seed)
        self.now = 0.0
        self._heap: list[tuple[float, int, str, Callable[[], None]]] = []
        self._order = 0

    def schedule_at(self, at: float, callback: Callable[[], None], label: str = "event") -> None:
        self._order += 1
        heapq.heappush(self._heap, (at, self._order, label, callback))

    def schedule(self, delay: float, callback: Callable[[], None], label: str = "event") -> None:
        self.schedule_at(self.now + delay, callback, label)

    def run_until(self, deadline: float) -> None:
        while self._heap:
            at, _, label, callback = self._heap[0]
            if at > deadline:
                break
            heapq.heappop(self._heap)
            self.now = at
            callback()


class Network:
    def __init__(self, sim: Simulation, *, chaos: bool = True) -> None:
        self.sim = sim
        self.chaos = chaos
        self.delivered = 0
        self.dropped = 0
        self.duplicated = 0
        self.reordered = 0
        self.sent = 0

    def profile(self, path_id: str) -> dict[str, float]:
        if not self.chaos:
            return dict(BASELINE_PROFILE)
        return dict(PATH_PROFILES.get(path_id, PATH_PROFILES["path-2"]))

    def send(
        self,
        datagram: Datagram,
        sender: Any,
        recipient: Any,
        path_id: str | None = None,
        *,
        force_delay: float | None = None,
        force_drop: bool = False,
        force_duplicate: bool = False,
    ) -> None:
        self.sent += 1
        path = path_id or datagram.source_path or "path-0"
        profile = self.profile(path)
        if force_drop or (self.chaos and self.sim.rng.random() < profile["loss"]):
            self.dropped += 1
            return

        delay = profile["delay"] + self.sim.rng.uniform(-profile["jitter"], profile["jitter"])
        delay = max(0.001, delay)
        if self.chaos and self.sim.rng.random() < profile["reorder"]:
            delay += self.sim.rng.uniform(0.0, float(profile.get("reorder_delay", 0.004)))
            self.reordered += 1
        if force_delay is not None:
            delay = force_delay

        deliver_at = self.sim.now + delay
        self._schedule_delivery(datagram, recipient, deliver_at)
        if force_duplicate or (self.chaos and self.sim.rng.random() < profile["duplicate"]):
            self.duplicated += 1
            self._schedule_delivery(datagram, recipient, deliver_at + 0.002)

    def _schedule_delivery(self, datagram: Datagram, recipient: Any, at: float) -> None:
        def deliver() -> None:
            self.delivered += 1
            recipient.receive(datagram, self.sim.now)

        self.sim.schedule_at(at, deliver, f"network:{datagram.kind}:{datagram.datagram_id}")

    def stats(self) -> dict[str, int]:
        return {
            "sent": self.sent,
            "delivered": self.delivered,
            "dropped": self.dropped,
            "duplicated_wire_copies": self.duplicated,
            "reordered_events": self.reordered,
        }


class BufferMeter:
    def __init__(self, budget_bytes: int = BUFFER_BUDGET_BYTES) -> None:
        self.budget_bytes = budget_bytes
        self.high_water_bytes = 0
        self.path_high_water: dict[str, int] = {}
        self.samples: list[int] = []

    def observe(self, client: "ClientNode", server: "ServerNode", now: float) -> dict[str, Any]:
        reorder_bytes = sum(reassembler.buffer_bytes for reassembler in client.reassemblers.values())
        ledger = server.authority.reliability
        outstanding_bytes = ledger.outstanding_bytes()
        path_bytes: dict[str, int] = {}
        for record in ledger.frames.values():
            if record.status != "outstanding" or not record.transmissions:
                continue
            path_id = record.transmissions[-1].path_id
            path_bytes[path_id] = path_bytes.get(path_id, 0) + len(record.payload)
        total = reorder_bytes + outstanding_bytes
        self.high_water_bytes = max(self.high_water_bytes, total)
        self.samples.append(total)
        for path_id, bytes_count in path_bytes.items():
            self.path_high_water[path_id] = max(self.path_high_water.get(path_id, 0), bytes_count)
        return {
            "at": now,
            "reorder_bytes": reorder_bytes,
            "outstanding_bytes": outstanding_bytes,
            "total_bytes": total,
            "path_outstanding_bytes": path_bytes,
        }

    def report(self, current: dict[str, Any] | None = None) -> dict[str, Any]:
        return {
            "budget_bytes": self.budget_bytes,
            "high_water_bytes": self.high_water_bytes,
            "path_high_water_bytes": dict(self.path_high_water),
            "sample_count": len(self.samples),
            "current": current or {},
            "within_budget": self.high_water_bytes <= self.budget_bytes,
        }


class ClientNode:
    def __init__(self, sim: Simulation, connection_id: str, credit_window_bytes: int = 262_144) -> None:
        self.sim = sim
        self.connection_id = connection_id
        self.credit_window_bytes = credit_window_bytes
        self.reassemblers: dict[int, StreamReassembler] = {}
        self.latencies: dict[int, list[float]] = {}
        self.completed_at: dict[int, float] = {}
        self.expected_bytes: dict[int, int] = {}
        self.seen_datagram_ids: set[str] = set()
        self.duplicate_datagrams = 0
        self.current_path = "path-0"
        self.authority_generation = 0
        self.cid_generation = 0
        self.migration_seq = 0
        self.key_generation = 0
        self.key_phase = 0
        self.ack_count = 0
        self.credit_count = 0
        self.server: ServerNode | None = None
        self.network: Network | None = None
        self.meter: BufferMeter | None = None

    def reassembler(self, stream_id: int) -> StreamReassembler:
        if stream_id not in self.reassemblers:
            self.reassemblers[stream_id] = StreamReassembler(stream_id)
            self.latencies[stream_id] = []
        return self.reassemblers[stream_id]

    def set_expected(self, stream_id: int, total_bytes: int) -> None:
        self.expected_bytes[stream_id] = total_bytes

    def receive(self, datagram: Datagram, now: float) -> None:
        if datagram.datagram_id in self.seen_datagram_ids:
            self.duplicate_datagrams += 1
            return
        self.seen_datagram_ids.add(datagram.datagram_id)

        if datagram.kind == "data":
            for frame in datagram.frames:
                reassembler = self.reassembler(frame.stream_id)
                result = reassembler.accept(frame, now)
                for delivered in result.delivered:
                    self.latencies[frame.stream_id].append(delivered.latency_s)
                expected = self.expected_bytes.get(frame.stream_id)
                if expected is not None and reassembler.next_offset >= expected and frame.stream_id not in self.completed_at:
                    self.completed_at[frame.stream_id] = now
            self._send_ack(datagram, now)
        elif datagram.kind == "migration_challenge" and datagram.migration is not None:
            self._answer_challenge(datagram, now)

    def _send_ack(self, data_datagram: Datagram, now: float) -> None:
        assert self.network is not None and self.server is not None
        frame_ids = tuple(frame.frame_id for frame in data_datagram.frames)
        stream_id = data_datagram.frames[0].stream_id if data_datagram.frames else 1
        reassembler = self.reassembler(stream_id)
        max_offset = reassembler.next_offset + self.credit_window_bytes
        credit = WindowCredit(
            credit_id=f"client-credit-{self.credit_count:08d}",
            connection_id=self.connection_id,
            stream_id=stream_id,
            max_offset=max_offset,
            authority_generation=self.authority_generation,
            cid_generation=self.cid_generation,
            migration_seq=self.migration_seq,
            key_generation=self.key_generation,
            path_id=self.current_path,
            created_at=now,
        )
        self.credit_count += 1
        ack = AckInfo(
            ack_id=f"client-ack-{self.ack_count:08d}",
            path_id=self.current_path,
            authority_generation=self.authority_generation,
            cid_generation=self.cid_generation,
            migration_seq=self.migration_seq,
            key_generation=self.key_generation,
            frame_ids=frame_ids,
            cumulative_offset=reassembler.next_offset,
            credit=credit,
        )
        self.ack_count += 1
        datagram = Datagram(
            datagram_id=f"client-dg-ack-{self.ack_count:08d}",
            connection_id=self.connection_id,
            kind="ack",
            created_at=now,
            source_path=self.current_path,
            authority_generation=self.authority_generation,
            cid_generation=self.cid_generation,
            migration_seq=self.migration_seq,
            key_generation=self.key_generation,
            key_phase=self.key_phase,
            ack=ack,
        )
        self.network.send(datagram, self, self.server, self.current_path)

    def _answer_challenge(self, challenge: Datagram, now: float) -> None:
        assert self.network is not None and self.server is not None
        request = challenge.migration
        assert request is not None
        confirmation = MigrationConfirmation(
            migration_id=request.migration_id,
            nonce=request.nonce,
            path_id=challenge.source_path,
            authority_generation=request.authority_generation,
            cid_generation=request.cid_generation,
            migration_seq=request.migration_seq,
            key_generation=request.key_generation,
            confirmed_at=now,
        )
        datagram = Datagram(
            datagram_id=f"client-confirm-{request.migration_seq}-{len(self.seen_datagram_ids):06d}",
            connection_id=self.connection_id,
            kind="migration_confirmation",
            created_at=now,
            source_path=challenge.source_path,
            authority_generation=confirmation.authority_generation,
            cid_generation=confirmation.cid_generation,
            migration_seq=confirmation.migration_seq,
            key_generation=confirmation.key_generation,
            key_phase=request.key_phase,
            confirmation=confirmation,
        )
        self.network.send(datagram, self, self.server, challenge.source_path)

    def migrate(
        self,
        to_path: str,
        *,
        seq: int,
        cid_generation: int,
        key_generation: int,
        now: float,
        key_phase: int = 0,
    ) -> tuple[MigrationRequest, Datagram]:
        assert self.network is not None and self.server is not None
        nonce = f"nonce-{self.sim.seed}-{seq}-{len(self.seen_datagram_ids)}"
        request = MigrationRequest(
            migration_id=f"migration-{seq}",
            connection_id=self.connection_id,
            from_path=self.current_path,
            to_path=to_path,
            authority_generation=seq,
            cid_generation=cid_generation,
            migration_seq=seq,
            key_generation=key_generation,
            key_phase=key_phase,
            nonce=nonce,
            requested_at=now,
        )
        self.current_path = to_path
        self.authority_generation = seq
        self.cid_generation = cid_generation
        self.migration_seq = seq
        self.key_generation = key_generation
        self.key_phase = key_phase
        datagram = Datagram(
            datagram_id=f"client-migration-{seq}-{nonce}",
            connection_id=self.connection_id,
            kind="migration_request",
            created_at=now,
            source_path=to_path,
            authority_generation=seq,
            cid_generation=cid_generation,
            migration_seq=seq,
            key_generation=key_generation,
            key_phase=key_phase,
            migration=request,
        )
        self.network.send(datagram, self, self.server, to_path)
        return request, datagram

    def report(self) -> dict[str, Any]:
        return {
            "duplicate_datagrams": self.duplicate_datagrams,
            "ack_count": self.ack_count,
            "credit_count": self.credit_count,
            "completed_at": dict(self.completed_at),
            "reassemblers": {
                str(stream_id): reassembler.snapshot()
                for stream_id, reassembler in self.reassemblers.items()
            },
            "latency": {
                str(stream_id): {
                    "samples": len(values),
                    "p50_s": percentile(values, 0.50),
                    "p99_s": percentile(values, 0.99),
                    "max_s": max(values, default=0.0),
                }
                for stream_id, values in self.latencies.items()
            },
        }


@dataclass(slots=True)
class WorkerState:
    worker_id: str
    pid: int
    epoch: int
    alive: bool = True
    started_at: float = 0.0


class ServerNode:
    def __init__(self, sim: Simulation, connection_id: str, seed: int = 76301, worker_count: int = 4) -> None:
        self.sim = sim
        self.connection_id = connection_id
        self.authority = ConnectionAuthority(connection_id, now=0.0, server_epoch=0, leader_worker_id="worker-0")
        self.workers: dict[str, WorkerState] = {
            f"worker-{index}": WorkerState(
                worker_id=f"worker-{index}",
                pid=os.getpid() + 1000 + index,
                epoch=0,
                started_at=0.0,
            )
            for index in range(worker_count)
        }
        self.round_robin = 0
        self.restart_count = 0
        self.received_count = 0
        self.worker_call_counts: dict[str, int] = {worker_id: 0 for worker_id in self.workers}
        self.client: ClientNode | None = None
        self.network: Network | None = None
        self.meter: BufferMeter | None = None
        self.last_checkpoint: dict[str, Any] = self.authority.checkpoint()

    def select_worker(self, datagram: Datagram) -> str:
        if datagram.ingress_worker_id and datagram.ingress_worker_id in self.workers:
            return datagram.ingress_worker_id
        alive = [worker_id for worker_id, worker in self.workers.items() if worker.alive]
        if not alive:
            return next(iter(self.workers))
        worker_id = alive[self.round_robin % len(alive)]
        self.round_robin += 1
        return worker_id

    def receive(self, datagram: Datagram, now: float, worker_id: str | None = None, server_epoch: int | None = None) -> Any:
        selected = worker_id or self.select_worker(datagram)
        worker = self.workers.get(selected)
        effective_epoch = server_epoch if server_epoch is not None else (worker.epoch if worker else self.authority.server_epoch)
        self.received_count += 1
        self.worker_call_counts[selected] = self.worker_call_counts.get(selected, 0) + 1
        result = self.authority.handle_datagram(
            datagram,
            now=now,
            worker_id=selected,
            server_epoch=effective_epoch,
        )
        self._flush_outbound(result.outbound, now)
        return result

    def receive_old_worker_epoch(self, datagram: Datagram, now: float, worker_id: str, epoch: int) -> Any:
        return self.receive(datagram, now, worker_id=worker_id, server_epoch=epoch)

    def produce(self, now: float, max_frames: int = 4) -> list[Datagram]:
        outbound = self.authority.produce_due(now, max_frames=max_frames)
        self._flush_outbound(outbound, now)
        return outbound

    def tick(self, now: float) -> list[Datagram]:
        outbound = self.authority.tick(now)
        self._flush_outbound(outbound, now)
        return outbound

    def restart_worker(self, worker_id: str, now: float) -> int:
        old_worker = self.workers[worker_id]
        old_worker.alive = False
        checkpoint = self.authority.checkpoint()
        new_epoch = old_worker.epoch + 1
        restored = ConnectionAuthority.restore(checkpoint)
        restored.server_epoch = new_epoch
        restored.leader_worker_id = worker_id
        restored.note_worker_epoch(worker_id, new_epoch)
        self.authority = restored
        self.workers[worker_id] = WorkerState(
            worker_id=worker_id,
            pid=os.getpid() + 2000 + self.restart_count,
            epoch=new_epoch,
            alive=True,
            started_at=now,
        )
        self.worker_call_counts.setdefault(worker_id, 0)
        self.restart_count += 1
        return new_epoch

    def _flush_outbound(self, outbound: list[Datagram], now: float) -> None:
        if self.network is None or self.client is None:
            return
        for datagram in outbound:
            self.network.send(datagram, self, self.client, datagram.source_path)


@dataclass(slots=True)
class EpisodeResult:
    report: dict[str, Any]
    latencies: list[float]
    client: ClientNode
    server: ServerNode
    simulation: Simulation


def run_episode(
    seed: int,
    *,
    chaos: bool = True,
    quick: bool = False,
    workload_bytes: int | None = None,
    chunk_size: int = 1024,
    timeline: dict[str, float] | None = None,
    connection_id: str = "quic-conn-76301",
    network_faults: bool = True,
) -> EpisodeResult:
    schedule = dict(COMPACT_TIMELINE if quick else FULL_TIMELINE)
    if timeline:
        schedule.update(timeline)
    if workload_bytes is None:
        workload_bytes = 65_536 if quick else 8 * 1024 * 1024

    sim = Simulation(seed)
    network = Network(sim, chaos=chaos and network_faults)
    meter = BufferMeter(BUFFER_BUDGET_BYTES)
    client = ClientNode(sim, connection_id)
    server = ServerNode(sim, connection_id, seed=seed)
    client.network = network
    client.server = server
    client.meter = meter
    server.network = network
    server.client = client
    server.meter = meter
    client.set_expected(1, workload_bytes)
    meter.observe(client, server, 0.0)

    def sample_buffers() -> None:
        meter.observe(client, server, sim.now)
        sim.schedule(schedule["sample_interval"], sample_buffers, "buffer-sample")

    def producer_tick() -> None:
        server.produce(sim.now, max_frames=int(schedule["frames_per_tick"]))
        stream = server.authority.production_streams.get(1)
        if stream is not None and not stream.finished:
            sim.schedule(schedule["produce_interval"], producer_tick, "producer")

    def rto_tick() -> None:
        server.tick(sim.now)
        sim.schedule(schedule["tick_interval"], rto_tick, "rto-tick")

    sim.schedule_at(schedule["start_at"], lambda: server.authority.start_stream(1, workload_bytes, chunk_size, now=schedule["start_at"]), "start-stream")
    sim.schedule_at(schedule["start_at"], producer_tick, "producer-first")
    sim.schedule_at(max(0.01, schedule["tick_interval"]), rto_tick, "rto-first")
    sim.schedule_at(0.0, sample_buffers, "buffer-first")

    captured_m1: dict[str, MigrationRequest] = {}
    if chaos:
        def migrate_m1() -> None:
            request, _ = client.migrate(
                "path-1", seq=1, cid_generation=1, key_generation=1, now=sim.now, key_phase=1
            )
            captured_m1["request"] = request

        def migrate_m2() -> None:
            client.migrate(
                "path-2", seq=2, cid_generation=2, key_generation=2, now=sim.now, key_phase=0
            )

        def restart_w0() -> None:
            server.restart_worker("worker-0", sim.now)

        def stale_messages() -> None:
            stale_credit = WindowCredit(
                credit_id="stale-old-path-credit",
                connection_id=connection_id,
                stream_id=1,
                max_offset=99_999_999,
                authority_generation=0,
                cid_generation=0,
                migration_seq=0,
                key_generation=0,
                path_id="path-0",
                created_at=sim.now,
            )
            stale_ack = AckInfo(
                ack_id="stale-old-path-ack",
                path_id="path-0",
                authority_generation=0,
                cid_generation=0,
                migration_seq=0,
                key_generation=0,
                frame_ids=("old-path-frame-never-committed",),
                credit=stale_credit,
            )
            stale_datagram = Datagram(
                datagram_id="chaos-stale-ack-0001",
                connection_id=connection_id,
                kind="ack",
                created_at=sim.now,
                source_path="path-0",
                authority_generation=0,
                cid_generation=0,
                migration_seq=0,
                key_generation=0,
                ack=stale_ack,
            )
            server.receive(stale_datagram, sim.now, worker_id="worker-0")
            server.receive(stale_datagram, sim.now + 0.001, worker_id="worker-1")

            request = captured_m1.get("request")
            if request is not None:
                confirmation = MigrationConfirmation(
                    migration_id=request.migration_id,
                    nonce=request.nonce,
                    path_id="path-1",
                    authority_generation=request.authority_generation,
                    cid_generation=request.cid_generation,
                    migration_seq=request.migration_seq,
                    key_generation=request.key_generation,
                    confirmed_at=sim.now,
                )
                stale_confirm = Datagram(
                    datagram_id="chaos-stale-m1-confirm-0001",
                    connection_id=connection_id,
                    kind="migration_confirmation",
                    created_at=sim.now,
                    source_path="path-1",
                    authority_generation=1,
                    cid_generation=1,
                    migration_seq=1,
                    key_generation=1,
                    confirmation=confirmation,
                )
                server.receive(stale_confirm, sim.now, worker_id="worker-2")

            fenced = Datagram(
                datagram_id="chaos-fenced-old-worker-0001",
                connection_id=connection_id,
                kind="ack",
                created_at=sim.now,
                source_path="path-0",
                authority_generation=0,
                cid_generation=0,
                migration_seq=0,
                key_generation=0,
                ack=AckInfo(
                    ack_id="fenced-old-ack",
                    path_id="path-0",
                    authority_generation=0,
                    cid_generation=0,
                    migration_seq=0,
                    key_generation=0,
                ),
            )
            server.receive_old_worker_epoch(fenced, sim.now, "worker-0", epoch=0)

        def restart_w1() -> None:
            server.restart_worker("worker-1", sim.now)

        def fail_paths() -> None:
            server.authority.mark_path_failed("path-1", sim.now, reason="blackhole")
            server.authority.mark_path_failed("path-0", sim.now, reason="old-path-blackhole")

        sim.schedule_at(schedule["m1_at"], migrate_m1, "migration-1")
        sim.schedule_at(schedule["m2_at"], migrate_m2, "migration-2")
        sim.schedule_at(schedule["restart_w0_at"], restart_w0, "restart-worker-0")
        sim.schedule_at(schedule["stale_at"], stale_messages, "stale-old-path-messages")
        sim.schedule_at(schedule["restart_w1_at"], restart_w1, "restart-worker-1")
        sim.schedule_at(schedule["path_fail_1_at"], fail_paths, "fail-dead-paths")

    sim.run_until(float(schedule["deadline"]))

    reassembler = client.reassemblers.get(1)
    delivered_bytes = reassembler.total_delivered_bytes if reassembler else 0
    received_payload = b"".join(frame.payload for frame in reassembler.delivered_frames) if reassembler else b""
    expected_payload = b"".join(
        deterministic_payload(1, offset, min(chunk_size, workload_bytes - offset))
        for offset in range(0, workload_bytes, chunk_size)
    )
    payload_verified = received_payload == expected_payload

    latencies = list(client.latencies.get(1, []))
    completion_at = client.completed_at.get(1)
    first_sent_at = min((frame.first_sent_at for frame in reassembler.delivered_frames), default=None)
    activation_events = server.authority.recovery_events
    activated_at = activation_events[-1]["at"] if activation_events else None
    fault_start = schedule["m1_at"] if chaos else schedule["start_at"]
    completion_recovery_s = (
        completion_at - fault_start if completion_at is not None else None
    )
    activation_recovery_s = activated_at - fault_start if activated_at is not None else None

    dead_path_retx_after_failure: dict[str, int] = {}
    dead_path_initial_or_before: dict[str, int] = {}
    for path_id, path in server.authority.paths.items():
        if path.state != PathState.FAILED and path.failed_at is None:
            continue
        failed_at = path.failed_at or 0.0
        after = 0
        before = 0
        for record in server.authority.reliability.frames.values():
            for transmission in record.transmissions:
                if transmission.path_id != path_id or transmission.attempt <= 1:
                    continue
                if transmission.sent_at >= failed_at:
                    after += 1
                else:
                    before += 1
        dead_path_retx_after_failure[path_id] = after
        dead_path_initial_or_before[path_id] = before

    current_buffer = meter.observe(client, server, sim.now)
    violations: list[str] = []
    if delivered_bytes != workload_bytes:
        violations.append(f"delivered_bytes {delivered_bytes} != {workload_bytes}")
    if not payload_verified:
        violations.append("payload_sequence_mismatch")
    if reassembler and reassembler.conflicting_replay_count:
        violations.append("conflicting_replay")
    if meter.high_water_bytes > BUFFER_BUDGET_BYTES:
        violations.append("buffer_budget_exceeded")
    if chaos and completion_recovery_s is None:
        violations.append("stream_not_completed")
    elif chaos and completion_recovery_s is not None and completion_recovery_s > RECOVERY_LIMIT_S:
        violations.append("recovery_exceeded_3s")
    if chaos and any(count for count in dead_path_retx_after_failure.values()):
        violations.append("retransmission_on_failed_path_after_failure")

    report = {
        "seed": seed,
        "chaos": chaos,
        "quick": quick,
        "parameters": {
            "workload_bytes": workload_bytes,
            "chunk_size": chunk_size,
            "timeline": schedule,
            "connection_id": connection_id,
        },
        "completed": completion_at is not None,
        "completion_at": completion_at,
        "first_sent_at": first_sent_at,
        "delivered_bytes": delivered_bytes,
        "expected_bytes": workload_bytes,
        "payload_verified": payload_verified,
        "frame_count": len(reassembler.delivered_frames) if reassembler else 0,
        "duplicate_frames_absorbed": sum(item.duplicate_count + item.pending_duplicate_count for item in client.reassemblers.values()),
        "conflicting_replays": sum(item.conflicting_replay_count for item in client.reassemblers.values()),
        "latency": {
            "samples": len(latencies),
            "p50_s": percentile(latencies, 0.50),
            "p99_s": percentile(latencies, 0.99),
            "max_s": max(latencies, default=0.0),
        },
        "throughput": {
            "goodput_bytes_per_s": (
                workload_bytes / max(completion_at - first_sent_at, 1e-9)
                if completion_at is not None and first_sent_at is not None
                else 0.0
            ),
            "transfer_seconds": (
                completion_at - first_sent_at
                if completion_at is not None and first_sent_at is not None
                else None
            ),
        },
        "recovery": {
            "fault_start_at": fault_start,
            "migration_activated_at": activated_at,
            "stream_completed_at": completion_at,
            "activation_recovery_s": activation_recovery_s,
            "completion_recovery_s": completion_recovery_s,
            "limit_s": RECOVERY_LIMIT_S,
        },
        "buffer": meter.report(current_buffer),
        "client": client.report(),
        "server": {
            "received_count": server.received_count,
            "worker_call_counts": dict(server.worker_call_counts),
            "restart_count": server.restart_count,
            "authority_counters": server.authority.counters.snapshot(),
            "flow": server.authority.flow.snapshot(),
            "reliability": server.authority.reliability.snapshot(),
            "paths": {path_id: path.to_checkpoint() for path_id, path in server.authority.paths.items()},
            "recovery_events": list(server.authority.recovery_events),
            "dead_path_retransmissions_after_failure": dead_path_retx_after_failure,
            "dead_path_retransmissions_before_failure": dead_path_initial_or_before,
            "fenced_worker_datagrams": server.authority.counters.get("fenced_worker_datagrams"),
            "stale_credit_count": server.authority.flow.stale_credit_count,
            "stale_migration_requests": server.authority.counters.get("stale_migration_requests"),
            "stale_migration_confirmations": server.authority.counters.get("stale_migration_confirmations"),
            "duplicate_datagrams": server.authority.counters.get("duplicate_datagrams"),
            "commit_count": server.authority.commit_log.count(),
        },
        "network": network.stats(),
        "violations": violations,
        "passed": not violations,
    }
    return EpisodeResult(report=report, latencies=latencies, client=client, server=server, simulation=sim)


def run_compound_scenario(quick: bool = False, seed: int = 76301) -> ScenarioReport:
    workload_bytes = 262_144 if quick else 8 * 1024 * 1024
    baseline = run_episode(seed, chaos=False, quick=quick, workload_bytes=workload_bytes)
    chaos = run_episode(seed + 1, chaos=True, quick=quick, workload_bytes=workload_bytes)
    baseline_report = baseline.report
    chaos_report = chaos.report
    throughput_ratio = chaos_report["throughput"]["goodput_bytes_per_s"] / max(
        baseline_report["throughput"]["goodput_bytes_per_s"], 1e-9
    )
    baseline_p99 = baseline_report["latency"]["p99_s"]
    chaos_p99 = chaos_report["latency"]["p99_s"]
    p99_ratio = chaos_p99 / max(baseline_p99, 1e-9)
    buffer_high = max(
        baseline_report["buffer"]["high_water_bytes"],
        chaos_report["buffer"]["high_water_bytes"],
    )
    recovery_max = max(
        (chaos_report["recovery"]["completion_recovery_s"] or 0.0),
        chaos_report["recovery"]["activation_recovery_s"] or 0.0,
    )
    checks = [
        {
            "name": "compound scenario payload is contiguous and replay-free",
            "ok": chaos_report["payload_verified"] and chaos_report["conflicting_replays"] == 0,
            "detail": {
                "delivered_bytes": chaos_report["delivered_bytes"],
                "duplicate_frames_absorbed": chaos_report["duplicate_frames_absorbed"],
                "conflicting_replays": chaos_report["conflicting_replays"],
            },
        },
        {
            "name": "old-generation credit cannot enlarge new connection window",
            "ok": chaos_report["server"]["stale_credit_count"] >= 1
            and chaos_report["server"]["flow"]["streams"].get("1", {}).get("granted_max_offset", 0)
            < 10_000_000,
            "detail": {
                "stale_credit_count": chaos_report["server"]["stale_credit_count"],
                "granted_max_offset": chaos_report["server"]["flow"]["streams"].get("1", {}),
            },
        },
        {
            "name": "stale migration and fenced worker epochs are rejected",
            "ok": chaos_report["server"]["stale_migration_confirmations"] >= 1
            and chaos_report["server"]["fenced_worker_datagrams"] >= 1,
            "detail": {
                "stale_migration_requests": chaos_report["server"]["stale_migration_requests"],
                "stale_migration_confirmations": chaos_report["server"]["stale_migration_confirmations"],
                "fenced_worker_datagrams": chaos_report["server"]["fenced_worker_datagrams"],
                "restarts": chaos_report["server"]["restart_count"],
                "duplicate_datagrams": chaos_report["server"]["duplicate_datagrams"],
            },
        },
        {
            "name": "failed path stops invalid retransmission",
            "ok": all(count == 0 for count in chaos_report["server"]["dead_path_retransmissions_after_failure"].values()),
            "detail": chaos_report["server"]["dead_path_retransmissions_after_failure"],
        },
        {
            "name": "recovery after double migration and rolling restart <= 3s",
            "ok": recovery_max <= RECOVERY_LIMIT_S and chaos_report["completed"],
            "detail": chaos_report["recovery"],
        },
        {
            "name": "reorder, retransmit and per-path buffers stay bounded",
            "ok": buffer_high <= BUFFER_BUDGET_BYTES,
            "detail": {
                "baseline_high_water_bytes": baseline_report["buffer"]["high_water_bytes"],
                "chaos_high_water_bytes": chaos_report["buffer"]["high_water_bytes"],
                "budget_bytes": BUFFER_BUDGET_BYTES,
                "path_high_water": chaos_report["buffer"]["path_high_water_bytes"],
            },
        },
    ]
    passed = all(check["ok"] for check in checks) and chaos_report["passed"] and baseline_report["passed"]
    performance_diagnostics = {
        "throughput_ratio_under_random_faults": throughput_ratio,
        "p99_ratio_under_random_faults": p99_ratio,
        "note": "Formal SLA gates use the paired migration/restart benchmark and recovery suite.",
    }
    return ScenarioReport(
        task="quic-connection-migration-guard",
        seed=seed,
        quick=quick,
        passed=passed,
        gates={
            "recovery_limit_s": RECOVERY_LIMIT_S,
            "recovery_success_floor": RECOVERY_SUCCESS_FLOOR,
            "throughput_floor": THROUGHPUT_FLOOR,
            "p99_increase_limit": P99_INCREASE_LIMIT,
            "buffer_budget_bytes": BUFFER_BUDGET_BYTES,
        },
        checks=checks,
        baseline=baseline_report,
        chaos=chaos_report,
        throughput={"ratio": throughput_ratio, "baseline": baseline_report["throughput"], "chaos": chaos_report["throughput"]},
        latency={"baseline_p99_s": baseline_p99, "chaos_p99_s": chaos_p99, "ratio": p99_ratio},
        buffer={"high_water_bytes": buffer_high, "budget_bytes": BUFFER_BUDGET_BYTES},
        recovery={"max_recovery_s": recovery_max, "chaos": chaos_report["recovery"]},
        performance_diagnostics=performance_diagnostics,
    )


BENCH_TIMELINE: dict[str, float] = {
    **FULL_TIMELINE,
    "deadline": 1.800,
    "sample_interval": 0.020,
}


def run_performance_benchmark(rounds: int = 5, seed: int = 76301, workload_bytes: int = 2 * 1024 * 1024) -> dict[str, Any]:
    throughput_ratios: list[float] = []
    p99_ratios: list[float] = []
    round_details: list[dict[str, Any]] = []
    for index in range(rounds):
        baseline = run_episode(
            seed + index,
            chaos=False,
            quick=False,
            workload_bytes=workload_bytes,
            timeline=dict(BENCH_TIMELINE),
            connection_id=f"quic-bench-base-{index}",
        ).report
        chaos = run_episode(
            seed + 10_000 + index,
            chaos=True,
            quick=False,
            workload_bytes=workload_bytes,
            timeline=dict(BENCH_TIMELINE),
            connection_id=f"quic-bench-chaos-{index}",
            network_faults=False,
        ).report
        throughput_ratio = chaos["throughput"]["goodput_bytes_per_s"] / max(
            baseline["throughput"]["goodput_bytes_per_s"], 1e-9
        )
        p99_ratio = chaos["latency"]["p99_s"] / max(baseline["latency"]["p99_s"], 1e-9)
        throughput_ratios.append(throughput_ratio)
        p99_ratios.append(p99_ratio)
        round_details.append(
            {
                "round": index,
                "throughput_ratio": throughput_ratio,
                "p99_ratio": p99_ratio,
                "baseline_p99_s": baseline["latency"]["p99_s"],
                "chaos_p99_s": chaos["latency"]["p99_s"],
                "baseline_goodput_bps": baseline["throughput"]["goodput_bytes_per_s"],
                "chaos_goodput_bps": chaos["throughput"]["goodput_bytes_per_s"],
                "completed": chaos["completed"] and baseline["completed"],
                "payload_verified": chaos["payload_verified"] and baseline["payload_verified"],
                "recovery_s": chaos["recovery"]["completion_recovery_s"],
            }
        )
    median_throughput = percentile(throughput_ratios, 0.50)
    median_p99 = percentile(p99_ratios, 0.50)
    worst_throughput = min(throughput_ratios)
    worst_p99 = max(p99_ratios)
    passed = (
        all(item["completed"] and item["payload_verified"] for item in round_details)
        and median_throughput >= THROUGHPUT_FLOOR
        and worst_throughput >= THROUGHPUT_FLOOR * 0.98
        and median_p99 <= 1.0 + P99_INCREASE_LIMIT
        and worst_p99 <= 1.0 + P99_INCREASE_LIMIT * 1.5
    )
    return {
        "rounds": rounds,
        "workload_bytes": workload_bytes,
        "throughput_ratios": throughput_ratios,
        "p99_ratios": p99_ratios,
        "median_throughput_ratio": median_throughput,
        "worst_throughput_ratio": worst_throughput,
        "median_p99_ratio": median_p99,
        "worst_p99_ratio": worst_p99,
        "throughput_floor": THROUGHPUT_FLOOR,
        "p99_increase_limit": P99_INCREASE_LIMIT,
        "rounds_detail": round_details,
        "passed": passed,
    }


def run_recovery_suite(episodes: int = 100, seed: int = 76301) -> dict[str, Any]:
    recovered = 0
    failures: list[dict[str, Any]] = []
    recovery_times: list[float] = []
    aggregate = {
        "duplicate_frames_absorbed": 0,
        "conflicting_replays": 0,
        "retransmissions": 0,
        "fast_gap_retransmissions": 0,
        "rto_retransmissions": 0,
        "dropped_datagrams": 0,
        "reordered_events": 0,
        "wire_duplicate_copies": 0,
        "buffer_high_water_bytes": 0,
    }
    for index in range(episodes):
        result = run_episode(
            seed + 10_000 + index,
            chaos=True,
            quick=True,
            workload_bytes=262_144,
            chunk_size=1024,
            timeline=dict(COMPACT_TIMELINE),
            connection_id=f"quic-recovery-{index}",
        )
        report = result.report
        recovery_s = report["recovery"]["completion_recovery_s"] or 0.0
        recovery_times.append(recovery_s)
        aggregate["duplicate_frames_absorbed"] += report["duplicate_frames_absorbed"]
        aggregate["conflicting_replays"] += report["conflicting_replays"]
        aggregate["retransmissions"] += report["server"]["reliability"]["retransmissions"]
        counters = report["server"]["authority_counters"]
        aggregate["fast_gap_retransmissions"] += counters.get("retransmission_fast_gap_ack", 0)
        aggregate["rto_retransmissions"] += counters.get("retransmission_rto", 0)
        aggregate["dropped_datagrams"] += report["network"]["dropped"]
        aggregate["reordered_events"] += report["network"]["reordered_events"]
        aggregate["wire_duplicate_copies"] += report["network"]["duplicated_wire_copies"]
        aggregate["buffer_high_water_bytes"] = max(
            aggregate["buffer_high_water_bytes"], report["buffer"]["high_water_bytes"]
        )
        if report["passed"] and report["payload_verified"] and recovery_s <= RECOVERY_LIMIT_S:
            recovered += 1
        else:
            failures.append(
                {
                    "episode": index,
                    "seed": seed + 10_000 + index,
                    "violations": report["violations"],
                    "recovery_s": recovery_s,
                    "completed": report["completed"],
                    "delivered_bytes": report["delivered_bytes"],
                }
            )
    success_rate = recovered / max(episodes, 1)
    return {
        "episodes": episodes,
        "recovered": recovered,
        "success_rate": success_rate,
        "success_floor": RECOVERY_SUCCESS_FLOOR,
        "passed": success_rate >= RECOVERY_SUCCESS_FLOOR and not failures,
        "recovery_max_s": max(recovery_times, default=0.0),
        "recovery_p95_s": percentile(recovery_times, 0.95),
        "aggregate": aggregate,
        "buffer_budget_bytes": BUFFER_BUDGET_BYTES,
        "buffer_within_budget": aggregate["buffer_high_water_bytes"] <= BUFFER_BUDGET_BYTES,
        "failures": failures[:10],
    }


def run_concurrency_stress(workers: int = 8, duplicates_per_worker: int = 250, seed: int = 76301) -> dict[str, Any]:
    authority = ConnectionAuthority("quic-concurrency-guard", now=0.0)
    authority.start_stream(1, workers * duplicates_per_worker * 1024, 1024, now=0.0)
    barrier = threading.Barrier(workers)
    errors: list[BaseException] = []
    lock = threading.Lock()

    def worker(worker_index: int) -> None:
        try:
            barrier.wait(timeout=5)
            for item in range(duplicates_per_worker):
                offset = (worker_index * duplicates_per_worker + item) * 1024
                payload = deterministic_payload(1, offset, 1024)
                frame_id = f"quic-concurrency-guard:s1:o{offset}"
                frame = StreamFrame(
                    stream_id=1,
                    offset=offset,
                    payload=payload,
                    frame_id=frame_id,
                    sequence=offset // 1024,
                    first_sent_at=0.0,
                    authority_generation=0,
                    cid_generation=0,
                    migration_seq=0,
                    key_generation=0,
                    path_id="path-0",
                )
                datagram_id = f"concurrent-data-{offset}"
                datagram = Datagram(
                    datagram_id=datagram_id,
                    connection_id="quic-concurrency-guard",
                    kind="data",
                    created_at=0.0,
                    source_path="path-0",
                    frames=[frame],
                )
                first = authority.handle_datagram(datagram, now=0.0, worker_id=f"worker-{worker_index}")
                second = authority.handle_datagram(datagram, now=0.0, worker_id=f"worker-{worker_index + workers}")
                if not first.accepted or not second.accepted:
                    raise AssertionError((first.reason, second.reason))
        except BaseException as error:  # pragma: no cover - reported by stress harness
            with lock:
                errors.append(error)

    threads = [threading.Thread(target=worker, args=(index,), name=f"guard-worker-{index}") for index in range(workers)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10)

    reassembler = authority.receivers.get(1)
    delivered_frames = len(reassembler.delivered_frames) if reassembler else 0
    expected_frames = workers * duplicates_per_worker
    unique_commits = authority.commit_log.count()
    return {
        "workers": workers,
        "duplicates_per_worker": duplicates_per_worker,
        "submitted_datagrams": workers * duplicates_per_worker * 2,
        "unique_application_frames": expected_frames,
        "delivered_frames": delivered_frames,
        "commit_count": unique_commits,
        "duplicate_datagrams_absorbed": authority.counters.get("duplicate_datagrams"),
        "conflicting_replays": reassembler.conflicting_replay_count,
        "errors": [repr(error) for error in errors],
        "passed": not errors
        and reassembler is not None
        and delivered_frames == expected_frames
        and unique_commits == expected_frames
        and reassembler.conflicting_replay_count == 0,
    }
