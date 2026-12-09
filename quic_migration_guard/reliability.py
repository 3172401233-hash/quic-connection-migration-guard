from __future__ import annotations

import base64
import threading
from dataclasses import dataclass, field
from typing import Any

from .model import StreamFrame


@dataclass(slots=True)
class Transmission:
    packet_id: int
    attempt: int
    path_id: str
    authority_generation: int
    cid_generation: int
    migration_seq: int
    key_generation: int
    key_phase: int
    sent_at: float
    payload_len: int
    datagram_id: str

    def to_checkpoint(self) -> dict[str, Any]:
        return {
            "packet_id": self.packet_id,
            "attempt": self.attempt,
            "path_id": self.path_id,
            "authority_generation": self.authority_generation,
            "cid_generation": self.cid_generation,
            "migration_seq": self.migration_seq,
            "key_generation": self.key_generation,
            "key_phase": self.key_phase,
            "sent_at": self.sent_at,
            "payload_len": self.payload_len,
            "datagram_id": self.datagram_id,
        }

    @classmethod
    def from_checkpoint(cls, data: dict[str, Any]) -> "Transmission":
        return cls(**data)


@dataclass(slots=True)
class FrameReliability:
    frame_id: str
    stream_id: int
    offset: int
    payload: bytes
    first_sent_at: float
    original_packet_id: int
    status: str = "outstanding"
    retx_count: int = 0
    last_sent_at: float = 0.0
    acked_at: float | None = None
    transmissions: list[Transmission] = field(default_factory=list)

    @property
    def outstanding_bytes(self) -> int:
        return len(self.payload) if self.status == "outstanding" else 0

    def to_checkpoint(self) -> dict[str, Any]:
        return {
            "frame_id": self.frame_id,
            "stream_id": self.stream_id,
            "offset": self.offset,
            "payload_b64": base64.b64encode(self.payload).decode("ascii"),
            "first_sent_at": self.first_sent_at,
            "original_packet_id": self.original_packet_id,
            "status": self.status,
            "retx_count": self.retx_count,
            "last_sent_at": self.last_sent_at,
            "acked_at": self.acked_at,
            "transmissions": [item.to_checkpoint() for item in self.transmissions],
        }

    @classmethod
    def from_checkpoint(cls, data: dict[str, Any]) -> "FrameReliability":
        return cls(
            frame_id=data["frame_id"],
            stream_id=data["stream_id"],
            offset=data["offset"],
            payload=base64.b64decode(data["payload_b64"]),
            first_sent_at=data["first_sent_at"],
            original_packet_id=data["original_packet_id"],
            status=data.get("status", "outstanding"),
            retx_count=data.get("retx_count", 0),
            last_sent_at=data.get("last_sent_at", 0.0),
            acked_at=data.get("acked_at"),
            transmissions=[Transmission.from_checkpoint(item) for item in data.get("transmissions", [])],
        )


class ReliabilityLedger:
    def __init__(self, max_retx_per_frame: int = 8) -> None:
        self.max_retx_per_frame = max_retx_per_frame
        self.frames: dict[str, FrameReliability] = {}
        self.packet_to_frame: dict[int, str] = {}
        self.next_packet_id = 1
        self.total_new_frames = 0
        self.total_retransmissions = 0
        self.acknowledged_frames = 0
        self.duplicate_acks = 0
        self.retx_by_path: dict[str, int] = {}
        self.retx_by_key_generation: dict[int, int] = {}
        self._lock = threading.RLock()

    def register_new(
        self,
        frame: StreamFrame,
        *,
        now: float,
        datagram_id: str,
    ) -> Transmission:
        with self._lock:
            packet_id = self.next_packet_id
            self.next_packet_id += 1
            record = FrameReliability(
                frame_id=frame.frame_id,
                stream_id=frame.stream_id,
                offset=frame.offset,
                payload=bytes(frame.payload),
                first_sent_at=frame.first_sent_at,
                original_packet_id=packet_id,
                last_sent_at=now,
            )
            transmission = self._make_transmission(frame, packet_id, attempt=1, now=now, datagram_id=datagram_id)
            record.transmissions.append(transmission)
            self.frames[frame.frame_id] = record
            self.packet_to_frame[packet_id] = frame.frame_id
            self.total_new_frames += 1
            return transmission

    def record_retransmission(
        self,
        frame_id: str,
        *,
        now: float,
        path_id: str,
        authority_generation: int,
        cid_generation: int,
        migration_seq: int,
        key_generation: int,
        key_phase: int,
        datagram_id: str,
    ) -> Transmission | None:
        with self._lock:
            record = self.frames.get(frame_id)
            if record is None or record.status != "outstanding":
                return None
            if record.retx_count >= self.max_retx_per_frame:
                return None
            packet_id = self.next_packet_id
            self.next_packet_id += 1
            record.retx_count += 1
            record.last_sent_at = now
            frame = StreamFrame(
                stream_id=record.stream_id,
                offset=record.offset,
                payload=record.payload,
                frame_id=record.frame_id,
                sequence=-1,
                first_sent_at=record.first_sent_at,
                authority_generation=authority_generation,
                cid_generation=cid_generation,
                migration_seq=migration_seq,
                key_generation=key_generation,
                path_id=path_id,
                packet_id=packet_id,
                attempt=record.retx_count + 1,
            )
            transmission = self._make_transmission(
                frame,
                packet_id,
                attempt=record.retx_count + 1,
                now=now,
                datagram_id=datagram_id,
            )
            record.transmissions.append(transmission)
            self.packet_to_frame[packet_id] = frame_id
            self.total_retransmissions += 1
            self.retx_by_path[path_id] = self.retx_by_path.get(path_id, 0) + 1
            self.retx_by_key_generation[key_generation] = (
                self.retx_by_key_generation.get(key_generation, 0) + 1
            )
            return transmission

    def acknowledge(self, frame_ids: tuple[str, ...] | list[str], now: float) -> int:
        acknowledged = 0
        with self._lock:
            for frame_id in frame_ids:
                record = self.frames.get(frame_id)
                if record is None:
                    continue
                if record.status == "acked":
                    self.duplicate_acks += 1
                    continue
                record.status = "acked"
                record.acked_at = now
                self.acknowledged_frames += 1
                acknowledged += 1
        return acknowledged

    def acknowledge_packet(self, packet_id: int, now: float) -> str | None:
        with self._lock:
            frame_id = self.packet_to_frame.get(packet_id)
            if frame_id is None:
                return None
            self.acknowledge((frame_id,), now)
            return frame_id

    def due_for_retransmission(self, now: float, rto_s: float) -> list[FrameReliability]:
        with self._lock:
            due = []
            for record in self.frames.values():
                if record.status != "outstanding":
                    continue
                if record.retx_count >= self.max_retx_per_frame:
                    continue
                if now - record.last_sent_at >= rto_s:
                    due.append(record)
            return sorted(due, key=lambda item: (item.stream_id, item.offset))

    def fast_retransmit_candidates(
        self,
        now: float,
        *,
        min_acked_successors: int = 2,
        grace_s: float = 0.010,
    ) -> list[FrameReliability]:
        with self._lock:
            by_stream: dict[int, list[FrameReliability]] = {}
            for record in self.frames.values():
                by_stream.setdefault(record.stream_id, []).append(record)
            candidates = []
            for records in by_stream.values():
                records.sort(key=lambda item: item.offset)
                for index, record in enumerate(records):
                    if record.status != "outstanding" or record.retx_count != 0:
                        continue
                    if now - record.last_sent_at < grace_s:
                        continue
                    acked_successors = 0
                    for successor in records[index + 1 :]:
                        if successor.status != "acked":
                            break
                        acked_successors += 1
                    if acked_successors >= min_acked_successors:
                        candidates.append(record)
            return sorted(candidates, key=lambda item: (item.stream_id, item.offset))

    def outstanding_bytes(self) -> int:
        with self._lock:
            return sum(record.outstanding_bytes for record in self.frames.values())

    def outstanding_frame_ids(self) -> set[str]:
        with self._lock:
            return {frame_id for frame_id, record in self.frames.items() if record.status == "outstanding"}

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "frames": len(self.frames),
                "next_packet_id": self.next_packet_id,
                "new_frames": self.total_new_frames,
                "retransmissions": self.total_retransmissions,
                "acked_frames": self.acknowledged_frames,
                "duplicate_acks": self.duplicate_acks,
                "outstanding_frames": sum(1 for record in self.frames.values() if record.status == "outstanding"),
                "outstanding_bytes": self.outstanding_bytes(),
                "retx_by_path": dict(self.retx_by_path),
                "retx_by_key_generation": dict(self.retx_by_key_generation),
            }

    def checkpoint(self) -> dict[str, Any]:
        with self._lock:
            return {
                "max_retx_per_frame": self.max_retx_per_frame,
                "next_packet_id": self.next_packet_id,
                "total_new_frames": self.total_new_frames,
                "total_retransmissions": self.total_retransmissions,
                "acknowledged_frames": self.acknowledged_frames,
                "duplicate_acks": self.duplicate_acks,
                "retx_by_path": dict(self.retx_by_path),
                "retx_by_key_generation": dict(self.retx_by_key_generation),
                "frames": {frame_id: record.to_checkpoint() for frame_id, record in self.frames.items()},
            }

    @classmethod
    def restore(cls, data: dict[str, Any]) -> "ReliabilityLedger":
        ledger = cls(max_retx_per_frame=data.get("max_retx_per_frame", 8))
        ledger.next_packet_id = data.get("next_packet_id", 1)
        ledger.total_new_frames = data.get("total_new_frames", 0)
        ledger.total_retransmissions = data.get("total_retransmissions", 0)
        ledger.acknowledged_frames = data.get("acknowledged_frames", 0)
        ledger.duplicate_acks = data.get("duplicate_acks", 0)
        ledger.retx_by_path = dict(data.get("retx_by_path", {}))
        ledger.retx_by_key_generation = {
            int(key): value for key, value in data.get("retx_by_key_generation", {}).items()
        }
        for frame_id, item in data.get("frames", {}).items():
            record = FrameReliability.from_checkpoint(item)
            ledger.frames[frame_id] = record
            for transmission in record.transmissions:
                ledger.packet_to_frame[transmission.packet_id] = frame_id
        return ledger

    @staticmethod
    def _make_transmission(
        frame: StreamFrame,
        packet_id: int,
        *,
        attempt: int,
        now: float,
        datagram_id: str,
    ) -> Transmission:
        return Transmission(
            packet_id=packet_id,
            attempt=attempt,
            path_id=frame.path_id,
            authority_generation=frame.authority_generation,
            cid_generation=frame.cid_generation,
            migration_seq=frame.migration_seq,
            key_generation=frame.key_generation,
            key_phase=frame.key_phase,
            sent_at=now,
            payload_len=len(frame.payload),
            datagram_id=datagram_id,
        )
