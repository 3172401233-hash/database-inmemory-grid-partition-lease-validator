"""Data models for the partition ownership state machine.

The whole simulation is deterministic and discrete-time: time is an integer
``tick`` (a "time slice"), and every input is an explicit event placed on a
tick.  All nodes (A, B, coordinator, clients) are simulated in-process; this
package never touches a real in-memory grid or network.

The module is written to stay compatible with Python 3.8.2 (standard
library + ``typing`` only).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional


class Phase(str, Enum):
    """Ownership phase of one partition at a time slice."""

    INIT = "INIT"
    OWNED = "OWNED"
    MIGRATING = "MIGRATING"
    LEASE_EXPIRED = "LEASE_EXPIRED"
    PROMOTED = "PROMOTED"
    RECOVERING = "RECOVERING"
    FENCED = "FENCED"


class Violation(str, Enum):
    """Why a client write is not legal under the ownership protocol."""

    ACCEPTED = "ACCEPTED"
    NO_OWNER = "NO_OWNER"
    LEASE_EXPIRED = "LEASE_EXPIRED"
    WRONG_OWNER = "WRONG_OWNER"
    EPOCH_FENCED = "EPOCH_FENCED"
    EPOCH_MISMATCH = "EPOCH_MISMATCH"


class ConflictKind(str, Enum):
    SPLIT_BRAIN_FORK = "SPLIT_BRAIN_FORK"
    STALE_FENCED_WRITE = "STALE_FENCED_WRITE"
    MISROUTED_WRITE = "MISROUTED_WRITE"


class RecoveryCode(str, Enum):
    OBSERVE_FAULT = "OBSERVE_FAULT"
    FREEZE_WRITE_PATH = "FREEZE_WRITE_PATH"
    WAIT_LEASE_EXPIRY = "WAIT_LEASE_EXPIRY"
    FENCE_OLD_OWNER = "FENCE_OLD_OWNER"
    PROMOTE_BACKUP = "PROMOTE_BACKUP"
    REJECT_STALE_WRITES = "REJECT_STALE_WRITES"
    QUARANTINE_ROGUE_WRITES = "QUARANTINE_ROGUE_WRITES"
    RECONCILE_VERSION = "RECONCILE_VERSION"
    REBUILD_OLD_OWNER_AS_BACKUP = "REBUILD_OLD_OWNER_AS_BACKUP"
    UPDATE_CLIENT_ROUTING = "UPDATE_CLIENT_ROUTING"
    RESUME_WRITES = "RESUME_WRITES"


# ---------------------------------------------------------------------------
# Input configuration and events
# ---------------------------------------------------------------------------


@dataclass
class PartitionConfig:
    """Initial ownership configuration of one partition."""

    partition: str
    owner: str
    lease_epoch: int = 1
    lease_ttl: int = 5
    backup: Optional[str] = None
    initial_version: int = 0
    granted_tick: int = 0


@dataclass
class Event:
    """Base class for every timed input event."""

    tick: int


@dataclass
class LeaseRenew(Event):
    """Owner asks the lease manager to renew its lease."""

    partition: str
    node: str
    success: bool = True
    ttl: int = 5
    reason: Optional[str] = None


@dataclass
class MigrationStart(Event):
    """Coordinator starts migrating ``source`` -> ``target`` (the backup)."""

    partition: str
    source: str
    target: str
    ttl: int = 5


@dataclass
class MigrationCommit(Event):
    """Coordinator commits the migration and switches the ownership epoch."""

    partition: str
    target: str
    success: bool = True
    new_epoch: Optional[int] = None
    ttl: int = 5
    reason: Optional[str] = None


@dataclass
class MigrationAbort(Event):
    """Migration is interrupted and the source keeps (or loses) the lease."""

    partition: str
    reason: str = "migration interrupted"


@dataclass
class PromoteBackup(Event):
    """Promote the backup to owner with a fresh lease and a new epoch."""

    partition: str
    backup: str
    new_epoch: Optional[int] = None
    ttl: int = 6
    reason: str = "backup promotion"


@dataclass
class NetworkIsolate(Event):
    """Simulated network partition: ``node`` cannot reach the control plane."""

    node: str
    scope: str = "all"


@dataclass
class NetworkHeal(Event):
    """Simulated network recovery for ``node``; queued fences are delivered."""

    node: str


@dataclass
class RouteUpdate(Event):
    """A client routing-table refresh (client-side view, not authority)."""

    partition: str
    client: str
    owner: str
    epoch: int


@dataclass
class BackupCatchUp(Event):
    """Observed replication checkpoint of a backup node."""

    partition: str
    node: str
    version: int


@dataclass
class ClientWrite(Event):
    """A client write attempt carrying the routing decision and fencing epoch."""

    write_id: str
    partition: str
    client: str
    routed_node: str
    epoch: int
    payload: str = ""
    base_version: Optional[int] = None


# ---------------------------------------------------------------------------
# Output records
# ---------------------------------------------------------------------------


@dataclass
class PartitionState:
    """Mutable authoritative ownership state of one partition."""

    partition: str
    owner: Optional[str]
    epoch: int
    phase: str
    lease_expires_at: int
    backup: Optional[str]
    data_version: int
    backup_versions: Dict[str, int] = field(default_factory=dict)
    renewal_failures: List[int] = field(default_factory=list)
    expiry_ticks: List[int] = field(default_factory=list)
    expired_lease_expires_at: List[int] = field(default_factory=list)
    pending_fence: Dict[str, int] = field(default_factory=dict)
    fenced_nodes: List[str] = field(default_factory=list)
    migration: Optional[Dict[str, Any]] = None
    observed_write_ids: List[str] = field(default_factory=list)
    route_updates: List[RouteUpdate] = field(default_factory=list)
    anomalies: List[str] = field(default_factory=list)


@dataclass
class WriteAudit:
    """Verdict for one write attempt against the canonical ownership FSM."""

    write: ClientWrite
    tick: int
    legal: bool
    verdict: str
    violations: List[str]
    legal_node: Optional[str]
    legal_epoch: Optional[int]
    assigned_version: Optional[int]


@dataclass
class SliceReport:
    """Per-time-slice answer: legal writer, epoch and canonical data version."""

    tick: int
    partition: str
    phase: str
    legal_node: Optional[str]
    legal_epoch: Optional[int]
    lease_expires_at: Optional[int]
    data_version: int
    writes: List[WriteAudit] = field(default_factory=list)
    notes: List[str] = field(default_factory=list)


@dataclass
class ConflictFinding:
    """A grouped conflict incident (fork, stale fence or misrouted writes)."""

    kind: str
    partition: str
    title: str
    write_ids: List[str]
    nodes: List[str]
    detail: Dict[str, Any] = field(default_factory=dict)


@dataclass
class RecoveryStep:
    """One ordered recovery action produced from the incident evidence."""

    order: int
    code: str
    title: str
    detail: str
    partition: str
    refs: List[str] = field(default_factory=list)


@dataclass
class Transition:
    """A state-machine / control-plane transition observed during the run."""

    tick: int
    partition: str
    kind: str
    from_state: str
    to_state: str
    node: Optional[str]
    epoch: Optional[int]
    detail: str = ""


@dataclass
class SimulationResult:
    """Complete deterministic output of one simulation run."""

    slices: List[SliceReport]
    audits: List[WriteAudit]
    transitions: List[Transition]
    conflicting_writes: List[ConflictFinding]
    recovery_order: List[RecoveryStep]
    states: Dict[str, PartitionState]
    notes: List[str] = field(default_factory=list)

    def audits_for(self, partition: str) -> List[WriteAudit]:
        return [a for a in self.audits if a.write.partition == partition]

    def slices_for(self, partition: str) -> List[SliceReport]:
        return [s for s in self.slices if s.partition == partition]

    def accepted_writes(self) -> List[WriteAudit]:
        return [a for a in self.audits if a.legal]

    def wrong_owner_writes(self) -> List[WriteAudit]:
        return [
            a for a in self.audits
            if Violation.WRONG_OWNER.value in a.violations
        ]

    def rejected_writes(self) -> List[WriteAudit]:
        return [a for a in self.audits if not a.legal]

    def has_split_brain(self, partition: Optional[str] = None) -> bool:
        return any(
            c.kind == ConflictKind.SPLIT_BRAIN_FORK.value
            and (partition is None or c.partition == partition)
            for c in self.conflicting_writes
        )

    def split_brain_nodes(self, partition: str) -> List[str]:
        nodes = set()
        for conflict in self.conflicting_writes:
            if (
                conflict.kind == ConflictKind.SPLIT_BRAIN_FORK.value
                and conflict.partition == partition
            ):
                nodes.update(conflict.nodes)
        return sorted(nodes)

    def to_dict(self) -> Dict[str, Any]:
        """JSON-friendly plain dictionary (enums are already string values)."""
        from dataclasses import asdict

        return asdict(self)
