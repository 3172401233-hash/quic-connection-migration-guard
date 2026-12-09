from __future__ import annotations

import hashlib
import threading
from dataclasses import dataclass

from .model import ReassemblyStatus, StreamFrame


@dataclass(frozen=True, slots=True)
class DeliveredFrame:
    stream_id: int
    offset: int
    payload: bytes
    frame_id: str
    delivered_at: float
    first_sent_at: float
    latency_s: float


@dataclass(frozen=True, slots=True)
class ReassemblyResult:
    status: ReassemblyStatus
    delivered: tuple[DeliveredFrame, ...]


@dataclass(slots=True)
class _PendingFrame:
    payload: bytes
    frame_id: str
    first_sent_at: float


class StreamReassembler:
    def __init__(self, stream_id: int, max_buffer_bytes: int = 4 * 1024 * 1024) -> None:
        self.stream_id = stream_id
        self.max_buffer_bytes = max_buffer_bytes
        self.next_offset = 0
        self.pending: dict[int, _PendingFrame] = {}
        self.delivered_frames: list[DeliveredFrame] = []
        self.delivered_digests: dict[int, str] = {}
        self.duplicate_count = 0
        self.pending_duplicate_count = 0
        self.conflicting_replay_count = 0
        self.out_of_order_count = 0
        self.buffer_bytes = 0
        self.high_water_bytes = 0
        self.total_delivered_bytes = 0
        self._lock = threading.RLock()

    @staticmethod
    def digest(payload: bytes) -> str:
        return hashlib.sha256(payload).hexdigest()

    def accept(self, frame: StreamFrame, now: float) -> ReassemblyResult:
        with self._lock:
            if frame.stream_id != self.stream_id:
                raise ValueError("frame belongs to another stream")

            if frame.offset < self.next_offset:
                digest = self.digest(frame.payload)
                known_digest = self.delivered_digests.get(frame.offset)
                if known_digest is not None and known_digest != digest:
                    self.conflicting_replay_count += 1
                    return ReassemblyResult(ReassemblyStatus.CONFLICTING_REPLAY, ())
                self.duplicate_count += 1
                return ReassemblyResult(ReassemblyStatus.DUPLICATE_ABSORBED, ())

            if frame.offset in self.pending:
                pending = self.pending[frame.offset]
                if pending.payload != frame.payload:
                    self.conflicting_replay_count += 1
                    return ReassemblyResult(ReassemblyStatus.CONFLICTING_REPLAY, ())
                self.pending_duplicate_count += 1
                return ReassemblyResult(ReassemblyStatus.DUPLICATE_PENDING, ())

            if self.buffer_bytes + len(frame.payload) > self.max_buffer_bytes:
                raise BufferError(
                    f"stream {self.stream_id} reassembly buffer limit exceeded"
                )

            if frame.offset > self.next_offset:
                self.pending[frame.offset] = _PendingFrame(
                    payload=bytes(frame.payload),
                    frame_id=frame.frame_id,
                    first_sent_at=frame.first_sent_at,
                )
                self.buffer_bytes += len(frame.payload)
                self.high_water_bytes = max(self.high_water_bytes, self.buffer_bytes)
                self.out_of_order_count += 1
                return ReassemblyResult(ReassemblyStatus.OUT_OF_ORDER, ())

            delivered: list[DeliveredFrame] = []
            self._deliver_locked(frame, now, delivered)

            while self.next_offset in self.pending:
                pending = self.pending.pop(self.next_offset)
                self.buffer_bytes -= len(pending.payload)
                next_frame = StreamFrame(
                    stream_id=self.stream_id,
                    offset=self.next_offset,
                    payload=pending.payload,
                    frame_id=pending.frame_id,
                    sequence=-1,
                    first_sent_at=pending.first_sent_at,
                    authority_generation=0,
                    cid_generation=0,
                    migration_seq=0,
                    key_generation=0,
                    path_id="",
                )
                self._deliver_locked(next_frame, now, delivered)

            return ReassemblyResult(ReassemblyStatus.DELIVERED, tuple(delivered))

    def _deliver_locked(
        self, frame: StreamFrame, now: float, output: list[DeliveredFrame]
    ) -> None:
        delivered = DeliveredFrame(
            stream_id=frame.stream_id,
            offset=frame.offset,
            payload=bytes(frame.payload),
            frame_id=frame.frame_id,
            delivered_at=now,
            first_sent_at=frame.first_sent_at,
            latency_s=max(0.0, now - frame.first_sent_at),
        )
        self.delivered_frames.append(delivered)
        self.delivered_digests[frame.offset] = self.digest(frame.payload)
        self.next_offset += len(frame.payload)
        self.total_delivered_bytes += len(frame.payload)
        output.append(delivered)

    def missing_offsets(self) -> list[int]:
        with self._lock:
            return sorted(self.pending)

    def snapshot(self) -> dict[str, object]:
        with self._lock:
            return {
                "stream_id": self.stream_id,
                "next_offset": self.next_offset,
                "buffer_bytes": self.buffer_bytes,
                "high_water_bytes": self.high_water_bytes,
                "pending_frames": len(self.pending),
                "delivered_frames": len(self.delivered_frames),
                "total_delivered_bytes": self.total_delivered_bytes,
                "duplicate_count": self.duplicate_count,
                "pending_duplicate_count": self.pending_duplicate_count,
                "conflicting_replay_count": self.conflicting_replay_count,
                "out_of_order_count": self.out_of_order_count,
            }


class BufferError(RuntimeError):
    pass
