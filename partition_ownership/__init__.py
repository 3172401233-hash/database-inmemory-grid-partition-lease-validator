"""Partition ownership state machine for the in-memory grid migration task.

All nodes are simulated in-process; see README.md for the protocol and
usage.  Compatible with Python 3.8.2.
"""

from .machine import OwnershipStateMachine, run_scenario
from .models import (
    BackupCatchUp,
    ClientWrite,
    ConflictFinding,
    ConflictKind,
    Event,
    LeaseRenew,
    MigrationAbort,
    MigrationCommit,
    MigrationStart,
    NetworkHeal,
    NetworkIsolate,
    PartitionConfig,
    PartitionState,
    Phase,
    PromoteBackup,
    RecoveryCode,
    RecoveryStep,
    RouteUpdate,
    SimulationResult,
    SliceReport,
    Transition,
    Violation,
    WriteAudit,
)
from .scenarios import migration_interruption_trace, split_brain_trace

__version__ = "1.0.0"

__all__ = [
    "OwnershipStateMachine",
    "run_scenario",
    "split_brain_trace",
    "migration_interruption_trace",
    "PartitionConfig",
    "PartitionState",
    "Phase",
    "Violation",
    "ConflictKind",
    "RecoveryCode",
    "Event",
    "LeaseRenew",
    "MigrationStart",
    "MigrationCommit",
    "MigrationAbort",
    "PromoteBackup",
    "NetworkIsolate",
    "NetworkHeal",
    "RouteUpdate",
    "BackupCatchUp",
    "ClientWrite",
    "WriteAudit",
    "SliceReport",
    "ConflictFinding",
    "RecoveryStep",
    "Transition",
    "SimulationResult",
]
