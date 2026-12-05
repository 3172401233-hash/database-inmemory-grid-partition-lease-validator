"""Focused unit tests for lease renewal, fencing and demo/serialization."""

import json
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from partition_ownership import (  # noqa: E402
    ClientWrite,
    LeaseRenew,
    MigrationCommit,
    MigrationStart,
    OwnershipStateMachine,
    PartitionConfig,
    PromoteBackup,
    Violation,
    run_scenario,
)
from partition_ownership.demo import build_demo_result, render_text  # noqa: E402


def _write(write_id, tick, node, epoch, base=0):
    return ClientWrite(
        tick=tick, write_id=write_id, partition="P", client="c",
        routed_node=node, epoch=epoch, base_version=base,
    )


class LeaseRenewalTests(unittest.TestCase):
    def test_successful_renewal_extends_lease(self):
        config = PartitionConfig(
            partition="P", owner="A", lease_epoch=1, lease_ttl=3,
            backup="B", granted_tick=0,
        )
        events = [
            LeaseRenew(tick=2, partition="P", node="A", success=True, ttl=5),
            _write("w-late", tick=6, node="A", epoch=1),
        ]
        result = run_scenario([config], events)
        audit = result.audits[0]
        self.assertTrue(audit.legal, audit.violations)
        self.assertEqual(audit.assigned_version, 1)
        slice_at_6 = result.slices_for("P")[6]
        self.assertEqual(slice_at_6.legal_node, "A")
        self.assertEqual(slice_at_6.lease_expires_at, 7)

    def test_without_renewal_same_write_is_expired(self):
        config = PartitionConfig(
            partition="P", owner="A", lease_epoch=1, lease_ttl=3,
            backup="B", granted_tick=0,
        )
        result = run_scenario([config], [_write("w-late", tick=6, node="A", epoch=1)])
        audit = result.audits[0]
        self.assertFalse(audit.legal)
        self.assertIn(Violation.LEASE_EXPIRED.value, audit.violations)
        self.assertIsNone(result.slices_for("P")[6].legal_node)

    def test_failed_renewal_does_not_extend_lease(self):
        config = PartitionConfig(
            partition="P", owner="A", lease_epoch=1, lease_ttl=2,
            backup="B", granted_tick=0,
        )
        events = [
            LeaseRenew(tick=1, partition="P", node="A", success=False, ttl=5),
            _write("w-exp", tick=2, node="A", epoch=1),
        ]
        result = run_scenario([config], events)
        audit = result.audits[0]
        self.assertFalse(audit.legal)
        self.assertIn(Violation.LEASE_EXPIRED.value, audit.violations)
        self.assertEqual(result.states["P"].renewal_failures, [1])


class MigrationFencingTests(unittest.TestCase):
    def test_migration_start_keeps_source_legal(self):
        config = PartitionConfig(
            partition="P", owner="A", lease_epoch=1, lease_ttl=10, backup="B"
        )
        events = [
            MigrationStart(tick=1, partition="P", source="A", target="B"),
            _write("w-a", tick=2, node="A", epoch=1),
            _write("w-b-early", tick=3, node="B", epoch=1),
        ]
        result = run_scenario([config], events)
        by_id = {a.write.write_id: a for a in result.audits}
        self.assertTrue(by_id["w-a"].legal)
        self.assertFalse(by_id["w-b-early"].legal)
        self.assertIn(Violation.WRONG_OWNER.value, by_id["w-b-early"].violations)
        self.assertEqual(result.slices_for("P")[2].legal_node, "A")
        self.assertEqual(result.slices_for("P")[3].legal_node, "A")

    def test_migration_commit_bumps_epoch_and_fences_old_owner(self):
        config = PartitionConfig(
            partition="P", owner="A", lease_epoch=1, lease_ttl=10, backup="B"
        )
        events = [
            MigrationStart(tick=1, partition="P", source="A", target="B"),
            _write("w1", tick=2, node="A", epoch=1),
            MigrationCommit(
                tick=3, partition="P", target="B", new_epoch=2, ttl=8
            ),
            _write("w2", tick=4, node="B", epoch=2),
            _write("w-old", tick=5, node="A", epoch=1),
        ]
        result = run_scenario([config], events)
        by_id = {a.write.write_id: a for a in result.audits}
        self.assertTrue(by_id["w1"].legal)
        self.assertTrue(by_id["w2"].legal)
        self.assertEqual(by_id["w2"].assigned_version, 2)
        stale = by_id["w-old"]
        self.assertFalse(stale.legal)
        self.assertIn(Violation.EPOCH_FENCED.value, stale.violations)
        self.assertIn(Violation.WRONG_OWNER.value, stale.violations)
        self.assertEqual(result.slices_for("P")[3].legal_node, "B")
        self.assertEqual(result.slices_for("P")[3].legal_epoch, 2)
        self.assertEqual(result.states["P"].epoch, 2)
        self.assertIn("A", result.states["P"].fenced_nodes)

    def test_promote_backup_without_explicit_epoch_increments(self):
        config = PartitionConfig(
            partition="P", owner="A", lease_epoch=7, lease_ttl=1, backup="B"
        )
        events = [PromoteBackup(tick=1, partition="P", backup="B", ttl=4)]
        result = run_scenario([config], events)
        self.assertEqual(result.states["P"].epoch, 8)
        self.assertEqual(result.slices_for("P")[1].legal_epoch, 8)

    def test_unknown_future_epoch_is_mismatch_not_fenced(self):
        config = PartitionConfig(
            partition="P", owner="A", lease_epoch=1, lease_ttl=10, backup="B"
        )
        result = run_scenario(
            [config], [_write("w-future", tick=2, node="A", epoch=9)]
        )
        audit = result.audits[0]
        self.assertFalse(audit.legal)
        self.assertIn(Violation.EPOCH_MISMATCH.value, audit.violations)
        self.assertNotIn(Violation.EPOCH_FENCED.value, audit.violations)

    def test_duplicate_partition_config_rejected(self):
        config = PartitionConfig(partition="P", owner="A")
        with self.assertRaises(ValueError):
            OwnershipStateMachine([config, config])


class DemoAndSerializationTests(unittest.TestCase):
    def test_demo_scenario_matches_prompt_story(self):
        result = build_demo_result()
        self.assertTrue(result.has_split_brain("P"))
        self.assertEqual(
            [a.write.write_id for a in result.accepted_writes()],
            ["w1", "w3", "w5"],
        )
        text = render_text(result)
        self.assertIn("模拟声明", text)
        self.assertIn("全部是进程内模拟节点", text)
        self.assertIn("恢复顺序", text)
        self.assertIn("SPLIT_BRAIN_FORK", text)

    def test_result_is_json_serializable(self):
        result = build_demo_result()
        payload = result.to_dict()
        encoded = json.dumps(payload, ensure_ascii=False)
        self.assertIn("w4", encoded)
        reloaded = json.loads(encoded)
        self.assertEqual(len(reloaded["slices"]), len(result.slices))
        self.assertTrue(reloaded["conflicting_writes"])
        self.assertTrue(reloaded["recovery_order"])
        self.assertEqual(
            [step["code"] for step in reloaded["recovery_order"]][-1],
            "RESUME_WRITES",
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
