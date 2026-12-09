"""Deterministic QUIC connection-migration authority and acceptance harness."""

from .authority import ConnectionAuthority, HandleResult
from .model import (
    AckInfo,
    Datagram,
    MigrationConfirmation,
    MigrationRequest,
    PathInfo,
    PathState,
    StreamFrame,
    WindowCredit,
)
from .reassembly import DeliveredFrame, StreamReassembler
from .reliability import ReliabilityLedger
from .simulator import ChaosScenario, ScenarioReport, run_compound_scenario

__version__ = "1.0.0"

__all__ = [
    "AckInfo",
    "ChaosScenario",
    "ConnectionAuthority",
    "Datagram",
    "DeliveredFrame",
    "HandleResult",
    "MigrationConfirmation",
    "MigrationRequest",
    "PathInfo",
    "PathState",
    "ReliabilityLedger",
    "ScenarioReport",
    "StreamFrame",
    "StreamReassembler",
    "WindowCredit",
    "run_compound_scenario",
]
