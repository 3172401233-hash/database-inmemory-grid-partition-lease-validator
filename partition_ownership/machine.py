"""Discrete-time partition ownership state machine.

The machine is the authoritative oracle for the simulated grid:

* A time slice is an integer tick.  At the start of every tick, leases whose
  ``expires_at <= tick`` are swept to ``LEASE_EXPIRED``.
* Events inside one tick are applied in their input order (a stable sort by
  tick keeps that order).
* A write is legal exactly when the partition has an active owner with a
  valid lease, the write is routed to that owner, and its fencing epoch
  equals the current ownership epoch.  Every legal write advances the
  canonical data version by one.
* Ownership switches (migration commit / backup promotion) bump the epoch and
  fence the previous owner; if the old owner is network-isolated the fence is
  queued and delivered on ``NetworkHeal``.

The machine does not execute real I/O; it only produces auditable reports.
"""

from __future__ import annotations

from collections import defaultdict
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

from .audit import build_recovery_plan, detect_conflicts
from .models import (
    BackupCatchUp,
    ClientWrite,
    ConflictFinding,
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
    RecoveryStep,
    RouteUpdate,
    SimulationResult,
    SliceReport,
    Transition,
    Violation,
    WriteAudit,
)

ACTIVE_PHASES = {
    Phase.OWNED.value,
    Phase.MIGRATING.value,
    Phase.PROMOTED.value,
}


class OwnershipStateMachine:
    """Deterministic FSM driven by :class:`Event` inputs."""

    def __init__(self, configs: Sequence[PartitionConfig]):
        if not configs:
            raise ValueError("at least one PartitionConfig is required")
        self.states: Dict[str, PartitionState] = {}
        for config in configs:
            if config.partition in self.states:
                raise ValueError(
                    "duplicate partition config: %s" % config.partition
                )
            if config.lease_ttl <= 0:
                raise ValueError("lease_ttl must be positive for %s" % config.partition)
            self.states[config.partition] = PartitionState(
                partition=config.partition,
                owner=config.owner,
                epoch=config.lease_epoch,
                phase=Phase.OWNED.value,
                lease_expires_at=config.granted_tick + config.lease_ttl,
                backup=config.backup,
                data_version=config.initial_version,
            )
        self.reachable: Dict[str, bool] = {}
        self.transitions: List[Transition] = []
        self.audits: List[WriteAudit] = []
        self.notes: List[str] = []
        self._slice_writes: Dict[Tuple[int, str], List[WriteAudit]] = defaultdict(list)
        self._slice_notes: Dict[Tuple[int, str], List[str]] = defaultdict(list)

    # ------------------------------------------------------------------ run

    def run(self, events: Iterable[Event]) -> SimulationResult:
        ordered = sorted(list(events), key=lambda event: event.tick)
        max_tick = ordered[-1].tick if ordered else 0
        buckets: Dict[int, List[Event]] = defaultdict(list)
        for event in ordered:
            if event.tick < 0:
                raise ValueError("event tick must be >= 0: %r" % (event,))
            buckets[event.tick].append(event)

        slices: List[SliceReport] = []
        for tick in range(0, max_tick + 1):
            self._sweep_lease_expiry(tick)
            for event in buckets.get(tick, []):
                self._dispatch(event, tick)
            for partition in self.states:
                slices.append(self._build_slice(tick, partition))

        conflicts = detect_conflicts(self.states, self.audits)
        recovery_order = build_recovery_plan(
            self.states, self.audits, conflicts, self.transitions
        )
        return SimulationResult(
            slices=slices,
            audits=list(self.audits),
            transitions=list(self.transitions),
            conflicting_writes=conflicts,
            recovery_order=recovery_order,
            states=dict(self.states),
            notes=list(self.notes),
        )

    # -------------------------------------------------------------- helpers

    def is_reachable(self, node: str) -> bool:
        return self.reachable.get(node, True)

    def _effective_owner(self, state: PartitionState, tick: int) -> Optional[str]:
        """Return the legal write node for ``tick`` or ``None``."""
        if (
            state.phase in ACTIVE_PHASES
            and state.owner is not None
            and tick < state.lease_expires_at
        ):
            return state.owner
        return None

    def _transition(
        self,
        tick: int,
        partition: str,
        kind: str,
        from_state: str,
        to_state: str,
        node: Optional[str] = None,
        epoch: Optional[int] = None,
        detail: str = "",
    ) -> Transition:
        transition = Transition(
            tick=tick,
            partition=partition,
            kind=kind,
            from_state=from_state,
            to_state=to_state,
            node=node,
            epoch=epoch,
            detail=detail,
        )
        self.transitions.append(transition)
        return transition

    def _note(self, tick: int, partition: str, message: str) -> None:
        self._slice_notes[(tick, partition)].append(message)
        self.notes.append("[t=%d %s] %s" % (tick, partition, message))

    def _build_slice(self, tick: int, partition: str) -> SliceReport:
        state = self.states[partition]
        legal_node = self._effective_owner(state, tick)
        return SliceReport(
            tick=tick,
            partition=partition,
            phase=state.phase,
            legal_node=legal_node,
            legal_epoch=state.epoch if legal_node is not None else None,
            lease_expires_at=state.lease_expires_at,
            data_version=state.data_version,
            writes=list(self._slice_writes.get((tick, partition), [])),
            notes=list(self._slice_notes.get((tick, partition), [])),
        )

    # ------------------------------------------------------------- ticking

    def _sweep_lease_expiry(self, tick: int) -> None:
        for partition, state in self.states.items():
            if state.phase in ACTIVE_PHASES and tick >= state.lease_expires_at:
                previous = state.phase
                state.phase = Phase.LEASE_EXPIRED.value
                state.expiry_ticks.append(tick)
                state.expired_lease_expires_at.append(state.lease_expires_at)
                self._transition(
                    tick,
                    partition,
                    "lease_expired",
                    previous,
                    state.phase,
                    node=state.owner,
                    epoch=state.epoch,
                    detail=(
                        "lease expires_at=%d reached at tick %d; "
                        "no legal writer until promotion"
                        % (state.lease_expires_at, tick)
                    ),
                )
                self._note(
                    tick,
                    partition,
                    "owner %s lease expired (expires_at=%d)"
                    % (state.owner, state.lease_expires_at),
                )

    def _dispatch(self, event: Event, tick: int) -> None:
        if isinstance(event, ClientWrite):
            self._handle_write(event, tick)
        elif isinstance(event, LeaseRenew):
            self._handle_lease_renew(event, tick)
        elif isinstance(event, MigrationStart):
            self._handle_migration_start(event, tick)
        elif isinstance(event, MigrationCommit):
            self._handle_migration_commit(event, tick)
        elif isinstance(event, MigrationAbort):
            self._handle_migration_abort(event, tick)
        elif isinstance(event, PromoteBackup):
            self._handle_promote_backup(event, tick)
        elif isinstance(event, NetworkIsolate):
            self._handle_network_isolate(event, tick)
        elif isinstance(event, NetworkHeal):
            self._handle_network_heal(event, tick)
        elif isinstance(event, RouteUpdate):
            self._handle_route_update(event, tick)
        elif isinstance(event, BackupCatchUp):
            self._handle_backup_catchup(event, tick)
        else:  # pragma: no cover - defensive
            raise TypeError("unknown event type: %r" % (event,))

    # -------------------------------------------------------------- events

    def _handle_write(self, event: ClientWrite, tick: int) -> None:
        state = self.states[event.partition]
        legal_owner = self._effective_owner(state, tick)
        violations: List[str] = []

        if legal_owner is None:
            if (
                state.phase == Phase.LEASE_EXPIRED.value
                or tick >= state.lease_expires_at
            ):
                violations.append(Violation.LEASE_EXPIRED.value)
            else:
                violations.append(Violation.NO_OWNER.value)

        if state.owner is not None and event.routed_node != state.owner:
            violations.append(Violation.WRONG_OWNER.value)

        if event.epoch != state.epoch:
            if event.epoch < state.epoch:
                violations.append(Violation.EPOCH_FENCED.value)
            else:
                violations.append(Violation.EPOCH_MISMATCH.value)

        legal = not violations
        assigned_version: Optional[int] = None
        if legal:
            state.data_version += 1
            assigned_version = state.data_version

        state.observed_write_ids.append(event.write_id)
        verdict = (
            Violation.ACCEPTED.value
            if legal
            else "REJECTED:" + violations[0]
        )
        audit = WriteAudit(
            write=event,
            tick=tick,
            legal=legal,
            verdict=verdict,
            violations=violations,
            legal_node=legal_owner,
            legal_epoch=state.epoch if legal_owner is not None else None,
            assigned_version=assigned_version,
        )
        self.audits.append(audit)
        self._slice_writes[(tick, event.partition)].append(audit)

    def _handle_lease_renew(self, event: LeaseRenew, tick: int) -> None:
        state = self.states[event.partition]
        if not event.success:
            state.renewal_failures.append(tick)
            detail = event.reason or "lease renewal request failed"
            self._transition(
                tick,
                event.partition,
                "lease_renew_failed",
                state.phase,
                state.phase,
                node=event.node,
                epoch=state.epoch,
                detail=detail,
            )
            self._note(
                tick, event.partition,
                "lease renewal failed for %s: %s" % (event.node, detail),
            )
            return

        if event.node != state.owner:
            message = "renewal from %s ignored; current owner is %s" % (
                event.node, state.owner,
            )
            state.anomalies.append("t=%d %s" % (tick, message))
            self._note(tick, event.partition, message)
            return

        if state.phase not in ACTIVE_PHASES:
            message = "renewal at tick %d rejected; partition phase=%s" % (
                tick, state.phase,
            )
            state.anomalies.append("t=%d %s" % (tick, message))
            self._note(tick, event.partition, message)
            return

        state.lease_expires_at = tick + event.ttl
        self._transition(
            tick,
            event.partition,
            "lease_renewed",
            state.phase,
            state.phase,
            node=event.node,
            epoch=state.epoch,
            detail="ttl=%d; lease now expires_at=%d"
            % (event.ttl, state.lease_expires_at),
        )

    def _handle_migration_start(self, event: MigrationStart, tick: int) -> None:
        state = self.states[event.partition]
        state.backup = event.target
        state.migration = {
            "source": event.source,
            "target": event.target,
            "started_tick": tick,
        }
        if state.owner == event.source and state.phase in ACTIVE_PHASES:
            previous = state.phase
            state.phase = Phase.MIGRATING.value
            self._transition(
                tick,
                event.partition,
                "migration_started",
                previous,
                state.phase,
                node=event.source,
                epoch=state.epoch,
                detail="migration %s -> %s started; source remains legal owner"
                % (event.source, event.target),
            )
        else:
            message = (
                "migration start for %s -> %s ignored: owner=%s phase=%s"
                % (event.source, event.target, state.owner, state.phase)
            )
            state.anomalies.append("t=%d %s" % (tick, message))
            self._note(tick, event.partition, message)

    def _handle_migration_commit(self, event: MigrationCommit, tick: int) -> None:
        state = self.states[event.partition]
        if not event.success:
            self._transition(
                tick,
                event.partition,
                "migration_commit_failed",
                state.phase,
                state.phase,
                node=event.target,
                epoch=state.epoch,
                detail=event.reason or "migration commit failed",
            )
            self._note(
                tick, event.partition,
                "migration commit to %s failed: %s"
                % (event.target, event.reason or "unknown"),
            )
            return

        new_epoch = event.new_epoch if event.new_epoch is not None else state.epoch + 1
        self._commit_ownership(
            tick=tick,
            partition=event.partition,
            new_owner=event.target,
            new_epoch=new_epoch,
            ttl=event.ttl,
            kind="migration_committed",
            headline="migration committed",
            reason=event.reason,
            phase_after=Phase.OWNED.value,
        )

    def _handle_migration_abort(self, event: MigrationAbort, tick: int) -> None:
        state = self.states[event.partition]
        previous = state.phase
        state.migration = None
        if state.phase == Phase.MIGRATING.value:
            state.phase = (
                Phase.OWNED.value
                if tick < state.lease_expires_at
                else Phase.LEASE_EXPIRED.value
            )
        self._transition(
            tick,
            event.partition,
            "migration_aborted",
            previous,
            state.phase,
            node=state.owner,
            epoch=state.epoch,
            detail=event.reason,
        )
        self._note(tick, event.partition, "migration aborted: %s" % event.reason)

    def _handle_promote_backup(self, event: PromoteBackup, tick: int) -> None:
        state = self.states[event.partition]
        state.backup = event.backup
        new_epoch = event.new_epoch if event.new_epoch is not None else state.epoch + 1
        self._commit_ownership(
            tick=tick,
            partition=event.partition,
            new_owner=event.backup,
            new_epoch=new_epoch,
            ttl=event.ttl,
            kind="backup_promoted",
            headline="backup promoted",
            reason=event.reason,
            phase_after=Phase.PROMOTED.value,
        )

    def _handle_network_isolate(self, event: NetworkIsolate, tick: int) -> None:
        self.reachable[event.node] = False
        self._transition(
            tick,
            "*",
            "network_isolate",
            "REACHABLE",
            "ISOLATED",
            node=event.node,
            epoch=None,
            detail="scope=%s; node %s cannot reach control plane"
            % (event.scope, event.node),
        )

    def _handle_network_heal(self, event: NetworkHeal, tick: int) -> None:
        self.reachable[event.node] = True
        self._transition(
            tick,
            "*",
            "network_healed",
            "ISOLATED",
            "REACHABLE",
            node=event.node,
            epoch=None,
            detail="node %s reconnected" % event.node,
        )
        for partition, state in self.states.items():
            pending_epoch = state.pending_fence.pop(event.node, None)
            if pending_epoch is None:
                continue
            if event.node not in state.fenced_nodes:
                state.fenced_nodes.append(event.node)
            self._transition(
                tick,
                partition,
                "fence_delivered_after_reconnect",
                state.phase,
                state.phase,
                node=event.node,
                epoch=pending_epoch,
                detail=(
                    "queued fencing epoch=%d delivered to recovered node %s; "
                    "its old writes are now rejected"
                    % (pending_epoch, event.node)
                ),
            )
            self._note(
                tick, partition,
                "fence epoch=%d delivered to recovered %s"
                % (pending_epoch, event.node),
            )

    def _handle_route_update(self, event: RouteUpdate, tick: int) -> None:
        state = self.states[event.partition]
        state.route_updates.append(event)
        drift = event.owner != state.owner or event.epoch != state.epoch
        detail = "client=%s route -> %s epoch=%d" % (
            event.client, event.owner, event.epoch,
        )
        if drift:
            detail += " (DRIFT: canonical owner=%s epoch=%d)" % (
                state.owner, state.epoch,
            )
            message = (
                "client %s route stale at t=%d: points to %s epoch=%d; "
                "canonical is %s epoch=%d"
                % (event.client, tick, event.owner, event.epoch,
                   state.owner, state.epoch)
            )
            state.anomalies.append("t=%d %s" % (tick, message))
            self._note(tick, event.partition, message)
        self._transition(
            tick,
            event.partition,
            "route_updated",
            state.phase,
            state.phase,
            node=event.owner,
            epoch=event.epoch,
            detail=detail,
        )

    def _handle_backup_catchup(self, event: BackupCatchUp, tick: int) -> None:
        state = self.states[event.partition]
        state.backup_versions[event.node] = event.version
        self._transition(
            tick,
            event.partition,
            "backup_catchup",
            state.phase,
            state.phase,
            node=event.node,
            epoch=state.epoch,
            detail="backup %s replicated to data_version=%d"
            % (event.node, event.version),
        )

    # ----------------------------------------------------- ownership switch

    def _commit_ownership(
        self,
        tick: int,
        partition: str,
        new_owner: str,
        new_epoch: int,
        ttl: int,
        kind: str,
        headline: str,
        phase_after: str,
        reason: Optional[str] = None,
    ) -> None:
        state = self.states[partition]
        previous_phase = state.phase
        old_owner = state.owner
        old_epoch = state.epoch
        old_expires_at = state.lease_expires_at

        state.owner = new_owner
        state.epoch = new_epoch
        state.lease_expires_at = tick + ttl
        state.phase = phase_after
        state.migration = None

        detail = (
            "%s: %s(epoch=%d, lease expires_at=%d) -> %s(epoch=%d, "
            "lease expires_at=%d)"
            % (
                headline, old_owner, old_epoch, old_expires_at,
                new_owner, new_epoch, state.lease_expires_at,
            )
        )
        if reason:
            detail += "; reason=%s" % reason
        self._transition(
            tick, partition, kind, previous_phase, state.phase,
            node=new_owner, epoch=new_epoch, detail=detail,
        )

        if old_owner is not None and old_owner != new_owner:
            if self.is_reachable(old_owner):
                if old_owner not in state.fenced_nodes:
                    state.fenced_nodes.append(old_owner)
                self._transition(
                    tick, partition, "fence_delivered", state.phase, state.phase,
                    node=old_owner, epoch=new_epoch,
                    detail="fencing epoch=%d delivered to %s"
                    % (new_epoch, old_owner),
                )
            else:
                state.pending_fence[old_owner] = new_epoch
                self._transition(
                    tick, partition, "fence_pending", state.phase, state.phase,
                    node=old_owner, epoch=new_epoch,
                    detail=(
                        "%s is network-isolated; fencing epoch=%d queued "
                        "until reconnect" % (old_owner, new_epoch)
                    ),
                )

            if tick < old_expires_at and not self.is_reachable(old_owner):
                message = (
                    "unsafe split-brain window at t=%d: %s lease still valid "
                    "(expires_at=%d) and fence cannot be delivered; %s may "
                    "keep accepting stale writes until reconnect/expiry"
                    % (tick, old_owner, old_expires_at, old_owner)
                )
                state.anomalies.append("t=%d %s" % (tick, message))
                self._note(tick, partition, message)
                self.notes.append("[t=%d %s] %s" % (tick, partition, message))


def run_scenario(
    configs: Sequence[PartitionConfig], events: Iterable[Event]
) -> SimulationResult:
    """Convenience entry point: build a machine and run a scenario."""
    return OwnershipStateMachine(configs).run(events)
