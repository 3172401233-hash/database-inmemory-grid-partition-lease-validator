"""Canonical simulated timelines used by the demo and the unittest suite.

Every node here (A, B, coordinator/lease manager, clients c1/c2/c3) is an
in-process simulation; there is no real network or storage.
"""

from __future__ import annotations

from typing import List, Tuple

from .models import (
    BackupCatchUp,
    ClientWrite,
    Event,
    LeaseRenew,
    MigrationAbort,
    MigrationCommit,
    MigrationStart,
    NetworkHeal,
    NetworkIsolate,
    PartitionConfig,
    PromoteBackup,
    RouteUpdate,
)


def split_brain_trace() -> Tuple[List[PartitionConfig], List[Event]]:
    """Prompt narrative: A lease unexpired while B already accepts writes.

    Timeline (tick = time slice):

    t=1  client c1 route -> A epoch 1
    t=2  A is network-isolated from the control plane
    t=3  migration A -> B starts (A remains the legal owner)
    t=4  w1 to A (epoch 1, base 0)                 -> legal, canonical v1
    t=5  unsafe route switch c2 -> B epoch 1;
         w2 to B (epoch 1, base 0)               -> WRONG_OWNER fork with w1
    t=6  coordinator promotes B with epoch 2 while A's lease (expires t=10)
         is still valid; A unreachable => fence pending
    t=7  route c2 -> B epoch 2; w3 to B (base 1)  -> legal, canonical v2
    t=8  A reconnects, fence delivered; w4 to A (epoch 1, base 1)
                                                      -> stale fenced conflict
    t=9  w5 to B epoch 2 (base 2)                 -> legal, canonical v3
    t=10 route c1 -> B epoch 2 (routing repair)
    """
    configs = [
        PartitionConfig(
            partition="P",
            owner="A",
            lease_epoch=1,
            lease_ttl=10,
            backup="B",
            initial_version=0,
            granted_tick=0,
        )
    ]
    events: List[Event] = [
        RouteUpdate(tick=1, partition="P", client="c1", owner="A", epoch=1),
        NetworkIsolate(tick=2, node="A", scope="coordinator"),
        MigrationStart(tick=3, partition="P", source="A", target="B", ttl=10),
        ClientWrite(
            tick=4, write_id="w1", partition="P", client="c1",
            routed_node="A", epoch=1, payload="create-order-1", base_version=0,
        ),
        RouteUpdate(tick=5, partition="P", client="c2", owner="B", epoch=1),
        ClientWrite(
            tick=5, write_id="w2", partition="P", client="c2",
            routed_node="B", epoch=1, payload="create-order-2", base_version=0,
        ),
        PromoteBackup(
            tick=6, partition="P", backup="B", new_epoch=2, ttl=8,
            reason="migration cutover while A lease still unexpired",
        ),
        RouteUpdate(tick=7, partition="P", client="c2", owner="B", epoch=2),
        ClientWrite(
            tick=7, write_id="w3", partition="P", client="c3",
            routed_node="B", epoch=2, payload="create-order-3", base_version=1,
        ),
        NetworkHeal(tick=8, node="A"),
        ClientWrite(
            tick=8, write_id="w4", partition="P", client="c1",
            routed_node="A", epoch=1, payload="create-order-4-stale",
            base_version=1,
        ),
        ClientWrite(
            tick=9, write_id="w5", partition="P", client="c3",
            routed_node="B", epoch=2, payload="create-order-5", base_version=2,
        ),
        RouteUpdate(tick=10, partition="P", client="c1", owner="B", epoch=2),
    ]
    return configs, events


def migration_interruption_trace() -> Tuple[List[PartitionConfig], List[Event]]:
    """Migration interrupted by lease-renewal failure -> expiry -> promotion.

    Timeline:

    t=1  route c1 -> A epoch 1
    t=2  migration A -> B starts
    t=3  w1 to A (base 0)                          -> legal canonical v1;
         backup B catches up to version 1
    t=4  A network-isolated
    t=5  lease renewal on A fails (control plane unreachable)
    t=6  migration commit fails; migration aborted; at slice start the
         A lease (expires_at=6) is swept to LEASE_EXPIRED
    t=7  backup B promoted with epoch 2 and fresh lease; A fence pending
    t=8  route c1 -> B epoch 2; w2 to B (base 1)  -> legal canonical v2
    t=9  A reconnects (fence delivered); stale w3 to A epoch 1 (base 1)
                                                      -> rejected conflict
    t=10 w4 to B epoch 2 (base 2)                  -> legal canonical v3
    """
    configs = [
        PartitionConfig(
            partition="P",
            owner="A",
            lease_epoch=1,
            lease_ttl=6,
            backup="B",
            initial_version=0,
            granted_tick=0,
        )
    ]
    events: List[Event] = [
        RouteUpdate(tick=1, partition="P", client="c1", owner="A", epoch=1),
        MigrationStart(tick=2, partition="P", source="A", target="B", ttl=6),
        ClientWrite(
            tick=3, write_id="w1", partition="P", client="c1",
            routed_node="A", epoch=1, payload="transfer-1", base_version=0,
        ),
        BackupCatchUp(tick=3, partition="P", node="B", version=1),
        NetworkIsolate(tick=4, node="A", scope="coordinator"),
        LeaseRenew(
            tick=5, partition="P", node="A", success=False, ttl=6,
            reason="coordinator unreachable during migration",
        ),
        MigrationCommit(
            tick=6, partition="P", target="B", success=False,
            reason="migration interrupted: source lease renewal failed",
        ),
        MigrationAbort(
            tick=6, partition="P",
            reason="renewal failure; abort hand-off and wait for lease expiry",
        ),
        PromoteBackup(
            tick=7, partition="P", backup="B", new_epoch=2, ttl=6,
            reason="A lease expired after renewal failure",
        ),
        RouteUpdate(tick=8, partition="P", client="c1", owner="B", epoch=2),
        ClientWrite(
            tick=8, write_id="w2", partition="P", client="c1",
            routed_node="B", epoch=2, payload="transfer-2", base_version=1,
        ),
        NetworkHeal(tick=9, node="A"),
        ClientWrite(
            tick=9, write_id="w3", partition="P", client="c1",
            routed_node="A", epoch=1, payload="transfer-3-stale",
            base_version=1,
        ),
        ClientWrite(
            tick=10, write_id="w4", partition="P", client="c2",
            routed_node="B", epoch=2, payload="transfer-4", base_version=2,
        ),
    ]
    return configs, events
