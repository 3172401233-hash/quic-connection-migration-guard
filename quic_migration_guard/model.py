from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class PathState(str, Enum):
    INITIAL = "initial"
    ACTIVE = "active"
    MIGRATING = "migrating"
    VALIDATED = "validated"
    SUPERSEDED = "superseded"
    FAILED = "failed"
    RETIRED = "retired"


class ReassemblyStatus(str, Enum):
    DELIVERED = "delivered"
    OUT_OF_ORDER = "out_of_order"
    DUPLICATE_ABSORBED = "duplicate_absorbed"
    DUPLICATE_PENDING = "duplicate_pending"
    CONFLICTING_REPLAY = "conflicting_replay"


@dataclass(frozen=True, slots=True)
class GenerationTuple:
    authority_generation: int
    cid_generation: int
    migration_seq: int
    key_generation: int

    def matches(self, other: "GenerationTuple") -> bool:
        return self == other


@dataclass(frozen=True, slots=True)
class WindowCredit:
    credit_id: str
    connection_id: str
    stream_id: int | None
    max_offset: int
    authority_generation: int
    cid_generation: int
    migration_seq: int
    key_generation: int
    path_id: str
    created_at: float

    @property
    def generation(self) -> GenerationTuple:
        return GenerationTuple(
            self.authority_generation,
            self.cid_generation,
            self.migration_seq,
            self.key_generation,
        )


@dataclass(frozen=True, slots=True)
class AckInfo:
    ack_id: str
    path_id: str
    authority_generation: int
    cid_generation: int
    migration_seq: int
    key_generation: int
    frame_ids: tuple[str, ...] = ()
    packet_ids: tuple[int, ...] = ()
    cumulative_offset: int | None = None
    received_offsets: tuple[int, ...] = ()
    credit: WindowCredit | None = None

    @property
    def generation(self) -> GenerationTuple:
        return GenerationTuple(
            self.authority_generation,
            self.cid_generation,
            self.migration_seq,
            self.key_generation,
        )


@dataclass(frozen=True, slots=True)
class StreamFrame:
    stream_id: int
    offset: int
    payload: bytes
    frame_id: str
    sequence: int
    first_sent_at: float
    authority_generation: int
    cid_generation: int
    migration_seq: int
    key_generation: int
    path_id: str
    key_phase: int = 0
    packet_id: int = 0
    attempt: int = 1


@dataclass(frozen=True, slots=True)
class MigrationRequest:
    migration_id: str
    connection_id: str
    from_path: str
    to_path: str
    authority_generation: int
    cid_generation: int
    migration_seq: int
    key_generation: int
    key_phase: int
    nonce: str
    requested_at: float

    @property
    def generation(self) -> GenerationTuple:
        return GenerationTuple(
            self.authority_generation,
            self.cid_generation,
            self.migration_seq,
            self.key_generation,
        )


@dataclass(frozen=True, slots=True)
class MigrationConfirmation:
    migration_id: str
    nonce: str
    path_id: str
    authority_generation: int
    cid_generation: int
    migration_seq: int
    key_generation: int
    confirmed_at: float

    @property
    def generation(self) -> GenerationTuple:
        return GenerationTuple(
            self.authority_generation,
            self.cid_generation,
            self.migration_seq,
            self.key_generation,
        )


@dataclass(slots=True)
class Datagram:
    datagram_id: str
    connection_id: str
    kind: str
    created_at: float
    source_path: str
    authority_generation: int = 0
    cid_generation: int = 0
    migration_seq: int = 0
    key_generation: int = 0
    key_phase: int = 0
    ingress_worker_id: str | None = None
    server_epoch: int = 0
    frames: list[StreamFrame] = field(default_factory=list)
    ack: AckInfo | None = None
    credit: WindowCredit | None = None
    migration: MigrationRequest | None = None
    confirmation: MigrationConfirmation | None = None
    challenge_nonce: str | None = None
    attempt: int = 1
    original_datagram_id: str | None = None


@dataclass(slots=True)
class PathInfo:
    path_id: str
    endpoint: str
    state: PathState
    created_at: float
    last_activity_at: float
    migration_seq: int = 0
    cid_generation: int = 0
    key_generation: int = 0
    nonce: str = ""
    challenge_id: str = ""
    failure_count: int = 0
    rtt_s: float = 0.02
    bytes_sent: int = 0
    bytes_received: int = 0
    retransmissions: int = 0
    last_failure_at: float | None = None
    validated_at: float | None = None
    failed_at: float | None = None

    def to_checkpoint(self) -> dict[str, Any]:
        return {
            "path_id": self.path_id,
            "endpoint": self.endpoint,
            "state": self.state.value,
            "created_at": self.created_at,
            "last_activity_at": self.last_activity_at,
            "migration_seq": self.migration_seq,
            "cid_generation": self.cid_generation,
            "key_generation": self.key_generation,
            "nonce": self.nonce,
            "challenge_id": self.challenge_id,
            "failure_count": self.failure_count,
            "rtt_s": self.rtt_s,
            "bytes_sent": self.bytes_sent,
            "bytes_received": self.bytes_received,
            "retransmissions": self.retransmissions,
            "last_failure_at": self.last_failure_at,
            "validated_at": self.validated_at,
            "failed_at": self.failed_at,
        }

    @classmethod
    def from_checkpoint(cls, data: dict[str, Any]) -> "PathInfo":
        return cls(
            path_id=data["path_id"],
            endpoint=data["endpoint"],
            state=PathState(data["state"]),
            created_at=data["created_at"],
            last_activity_at=data["last_activity_at"],
            migration_seq=data.get("migration_seq", 0),
            cid_generation=data.get("cid_generation", 0),
            key_generation=data.get("key_generation", 0),
            nonce=data.get("nonce", ""),
            challenge_id=data.get("challenge_id", ""),
            failure_count=data.get("failure_count", 0),
            rtt_s=data.get("rtt_s", 0.02),
            bytes_sent=data.get("bytes_sent", 0),
            bytes_received=data.get("bytes_received", 0),
            retransmissions=data.get("retransmissions", 0),
            last_failure_at=data.get("last_failure_at"),
            validated_at=data.get("validated_at"),
            failed_at=data.get("failed_at"),
        )
