"""Unittest coverage for the dual-master / split-brain migration trace."""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from partition_ownership import (  # noqa: E402
    ConflictKind,
    OwnershipStateMachine,
    RecoveryCode,
    Violation,
    split_brain_trace,
)


class SplitBrainTraceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        configs, events = split_brain_trace()
        cls.result = OwnershipStateMachine(configs).run(events)
        cls.slices = {
            report.tick: report
            for report in cls.result.slices
            if report.partition == "P"
        }
        cls.audits = {
            audit.write.write_id: audit for audit in cls.result.audits
        }

    def test_every_slice_reports_legal_node_epoch_and_version(self):
        # tick -> (legal node, legal epoch, canonical data version)
        expected = {
            0: ("A", 1, 0),
            1: ("A", 1, 0),
            2: ("A", 1, 0),
            3: ("A", 1, 0),
            4: ("A", 1, 1),  # w1 legal on A while A lease valid
            5: ("A", 1, 1),  # w2 to early-B rejected; canonical stays v1
            6: ("B", 2, 1),  # epoch bump / promotion at t6
            7: ("B", 2, 2),  # w3 legal
            8: ("B", 2, 2),  # stale w4 from recovered A rejected
            9: ("B", 2, 3),  # w5 legal
            10: ("B", 2, 3),
        }
        self.assertEqual(set(self.slices), set(expected))
        for tick, (node, epoch, version) in expected.items():
            report = self.slices[tick]
            self.assertEqual(report.legal_node, node, msg="tick=%d node" % tick)
            self.assertEqual(report.legal_epoch, epoch, msg="tick=%d epoch" % tick)
            self.assertEqual(
                report.data_version, version, msg="tick=%d version" % tick
            )

    def test_legal_chain_is_w1_w3_w5(self):
        legal = self.result.accepted_writes()
        self.assertEqual(
            [audit.write.write_id for audit in legal], ["w1", "w3", "w5"]
        )
        self.assertEqual(
            [audit.assigned_version for audit in legal], [1, 2, 3]
        )

    def test_early_b_write_is_wrong_owner(self):
        w2 = self.audits["w2"]
        self.assertFalse(w2.legal)
        self.assertEqual(w2.verdict, "REJECTED:" + Violation.WRONG_OWNER.value)
        self.assertIn(Violation.WRONG_OWNER.value, w2.violations)
        self.assertNotIn(Violation.EPOCH_FENCED.value, w2.violations)
        self.assertEqual(w2.legal_node, "A")
        self.assertIsNone(w2.assigned_version)

    def test_recovered_a_stale_write_is_fenced(self):
        w4 = self.audits["w4"]
        self.assertFalse(w4.legal)
        self.assertIn(Violation.WRONG_OWNER.value, w4.violations)
        self.assertIn(Violation.EPOCH_FENCED.value, w4.violations)
        self.assertEqual(w4.write.epoch, 1)
        self.assertEqual(w4.legal_epoch, 2)
        self.assertIsNone(w4.assigned_version)

    def test_two_causal_forks_detected_as_dual_master(self):
        self.assertTrue(self.result.has_split_brain("P"))
        self.assertEqual(self.result.split_brain_nodes("P"), ["A", "B"])
        forks = [
            conflict
            for conflict in self.result.conflicting_writes
            if conflict.kind == ConflictKind.SPLIT_BRAIN_FORK.value
        ]
        self.assertEqual(
            sorted(conflict.detail["base_version"] for conflict in forks),
            [0, 1],
        )
        fork_base_0 = next(c for c in forks if c.detail["base_version"] == 0)
        self.assertEqual(fork_base_0.write_ids, ["w1", "w2"])
        self.assertEqual(
            fork_base_0.detail["branches"], {"A": ["w1"], "B": ["w2"]}
        )
        fork_base_1 = next(c for c in forks if c.detail["base_version"] == 1)
        self.assertEqual(fork_base_1.write_ids, ["w3", "w4"])
        self.assertEqual(
            fork_base_1.detail["branches"], {"B": ["w3"], "A": ["w4"]}
        )

    def test_stale_and_misrouted_conflict_groups(self):
        stale = [
            c for c in self.result.conflicting_writes
            if c.kind == ConflictKind.STALE_FENCED_WRITE.value
        ]
        self.assertEqual(len(stale), 1)
        self.assertEqual(stale[0].write_ids, ["w4"])
        self.assertEqual(stale[0].detail["w4"]["current_epoch"], 2)

        misrouted = [
            c for c in self.result.conflicting_writes
            if c.kind == ConflictKind.MISROUTED_WRITE.value
        ]
        self.assertEqual(len(misrouted), 1)
        self.assertEqual(misrouted[0].write_ids, ["w2"])

    def test_wrong_owner_output_lists_bad_writes(self):
        wrong = self.result.wrong_owner_writes()
        self.assertEqual(
            [audit.write.write_id for audit in wrong], ["w2", "w4"]
        )

    def test_fence_was_queued_while_a_isolated_and_delivered_on_heal(self):
        transitions = [
            (t.tick, t.kind, t.node, t.epoch)
            for t in self.result.transitions
            if t.partition == "P"
        ]
        self.assertIn((6, "fence_pending", "A", 2), transitions)
        self.assertIn(
            (8, "fence_delivered_after_reconnect", "A", 2), transitions
        )
        self.assertIn((6, "backup_promoted", "B", 2), transitions)

    def test_unsafe_switch_window_is_recorded(self):
        self.assertTrue(
            any("split-brain window" in note for note in self.result.notes)
        )
        state = self.result.states["P"]
        self.assertEqual(state.owner, "B")
        self.assertEqual(state.epoch, 2)
        self.assertIn("A", state.fenced_nodes)
        self.assertEqual(state.pending_fence, {})

    def test_recovery_order_is_safe_and_total(self):
        codes = [step.code for step in self.result.recovery_order]
        required = [
            RecoveryCode.OBSERVE_FAULT.value,
            RecoveryCode.FREEZE_WRITE_PATH.value,
            RecoveryCode.FENCE_OLD_OWNER.value,
            RecoveryCode.PROMOTE_BACKUP.value,
            RecoveryCode.REJECT_STALE_WRITES.value,
            RecoveryCode.QUARANTINE_ROGUE_WRITES.value,
            RecoveryCode.RECONCILE_VERSION.value,
            RecoveryCode.REBUILD_OLD_OWNER_AS_BACKUP.value,
            RecoveryCode.UPDATE_CLIENT_ROUTING.value,
            RecoveryCode.RESUME_WRITES.value,
        ]
        for code in required:
            self.assertIn(code, codes)
        position = {code: index for index, code in enumerate(codes)}
        self.assertLess(
            position[RecoveryCode.FENCE_OLD_OWNER.value],
            position[RecoveryCode.PROMOTE_BACKUP.value],
        )
        self.assertLess(
            position[RecoveryCode.QUARANTINE_ROGUE_WRITES.value],
            position[RecoveryCode.RECONCILE_VERSION.value],
        )
        self.assertLess(
            position[RecoveryCode.RECONCILE_VERSION.value],
            position[RecoveryCode.REBUILD_OLD_OWNER_AS_BACKUP.value],
        )
        self.assertLess(
            position[RecoveryCode.REBUILD_OLD_OWNER_AS_BACKUP.value],
            position[RecoveryCode.UPDATE_CLIENT_ROUTING.value],
        )
        self.assertLess(
            position[RecoveryCode.UPDATE_CLIENT_ROUTING.value],
            position[RecoveryCode.RESUME_WRITES.value],
        )
        self.assertEqual(codes[-1], RecoveryCode.RESUME_WRITES.value)
        orders = [step.order for step in self.result.recovery_order]
        self.assertEqual(orders, list(range(1, len(orders) + 1)))


if __name__ == "__main__":
    unittest.main(verbosity=2)
