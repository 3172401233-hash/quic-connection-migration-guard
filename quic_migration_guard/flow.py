from __future__ import annotations

import threading
from dataclasses import dataclass

from .model import GenerationTuple, WindowCredit


@dataclass(slots=True)
class StreamSendWindow:
    stream_id: int
    granted_max_offset: int = 0
    next_send_offset: int = 0
    sent_bytes: int = 0
    stale_credit_count: int = 0
    accepted_credit_count: int = 0

    def available_bytes(self) -> int:
        return max(0, self.granted_max_offset - self.next_send_offset)

    def can_send(self, offset: int, length: int) -> bool:
        return offset == self.next_send_offset and offset + length <= self.granted_max_offset

    def record_sent(self, length: int) -> None:
        self.next_send_offset += length
        self.sent_bytes += length


class FlowController:
    def __init__(self, initial_window_bytes: int = 262_144) -> None:
        self.initial_window_bytes = initial_window_bytes
        self.streams: dict[int, StreamSendWindow] = {}
        self.connection_granted_offset = initial_window_bytes
        self.connection_next_offset = 0
        self.stale_credit_count = 0
        self.non_monotonic_credit_count = 0
        self.accepted_credit_count = 0
        self._lock = threading.RLock()

    def stream(self, stream_id: int) -> StreamSendWindow:
        with self._lock:
            if stream_id not in self.streams:
                self.streams[stream_id] = StreamSendWindow(
                    stream_id=stream_id,
                    granted_max_offset=self.initial_window_bytes,
                )
            return self.streams[stream_id]

    def accept_credit(
        self,
        credit: WindowCredit,
        current_generation: GenerationTuple,
    ) -> tuple[bool, str]:
        with self._lock:
            if credit.generation != current_generation:
                self.stale_credit_count += 1
                window = self.streams.get(credit.stream_id or -1)
                if window is not None:
                    window.stale_credit_count += 1
                return False, "stale_generation_credit"

            if credit.stream_id is None:
                if credit.max_offset < self.connection_granted_offset:
                    self.non_monotonic_credit_count += 1
                    return False, "non_monotonic_window"
                self.connection_granted_offset = credit.max_offset
            else:
                window = self.stream(credit.stream_id)
                if credit.max_offset < window.granted_max_offset:
                    self.non_monotonic_credit_count += 1
                    return False, "non_monotonic_window"
                window.granted_max_offset = credit.max_offset
                window.accepted_credit_count += 1

            self.accepted_credit_count += 1
            return True, "accepted"

    def can_send_frame(self, stream_id: int, offset: int, length: int) -> bool:
        with self._lock:
            return self.stream(stream_id).can_send(offset, length)

    def record_sent(self, stream_id: int, length: int) -> None:
        with self._lock:
            self.stream(stream_id).record_sent(length)
            self.connection_next_offset += length

    def snapshot(self) -> dict[str, object]:
        with self._lock:
            return {
                "initial_window_bytes": self.initial_window_bytes,
                "connection_granted_max_offset": self.connection_granted_offset,
                "connection_next_offset": self.connection_next_offset,
                "accepted_credit_count": self.accepted_credit_count,
                "stale_credit_count": self.stale_credit_count,
                "non_monotonic_credit_count": self.non_monotonic_credit_count,
                "streams": {
                    str(stream_id): {
                        "granted_max_offset": window.granted_max_offset,
                        "next_send_offset": window.next_send_offset,
                        "sent_bytes": window.sent_bytes,
                        "available_bytes": window.available_bytes(),
                        "accepted_credit_count": window.accepted_credit_count,
                        "stale_credit_count": window.stale_credit_count,
                    }
                    for stream_id, window in self.streams.items()
                },
            }

    def checkpoint(self) -> dict[str, object]:
        return self.snapshot()

    @classmethod
    def restore(cls, data: dict[str, object]) -> "FlowController":
        controller = cls(initial_window_bytes=int(data.get("initial_window_bytes", 262_144)))
        controller.connection_granted_offset = int(data.get("connection_granted_max_offset", controller.initial_window_bytes))
        controller.connection_next_offset = int(data.get("connection_next_offset", 0))
        controller.stale_credit_count = int(data.get("stale_credit_count", 0))
        controller.non_monotonic_credit_count = int(data.get("non_monotonic_credit_count", 0))
        controller.accepted_credit_count = int(data.get("accepted_credit_count", 0))
        for stream_id, item in data.get("streams", {}).items():
            window = StreamSendWindow(
                stream_id=int(stream_id),
                granted_max_offset=int(item.get("granted_max_offset", controller.initial_window_bytes)),
                next_send_offset=int(item.get("next_send_offset", 0)),
                sent_bytes=int(item.get("sent_bytes", 0)),
                stale_credit_count=int(item.get("stale_credit_count", 0)),
                accepted_credit_count=int(item.get("accepted_credit_count", 0)),
            )
            controller.streams[window.stream_id] = window
        return controller
