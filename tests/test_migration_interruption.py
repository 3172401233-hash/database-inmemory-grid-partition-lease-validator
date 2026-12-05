"""Unittest coverage for migration interruption / renewal failure / promotion."""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from partition_ownership import (  # noqa: E402
    ConflictKind,
    OwnershipStateMachine,
    RecoveryCode,
    Violation,
    migration_interruption_trace,
)


class MigrationInterruptionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        configs, events = migration_interruption_trace()
        cls.result = OwnershipStateMachine(configs).run(events)
        cls.slices = {
            report.tick: report
            for report in cls.result.slices
            if report.partition == "P"
        }
        cls.audits = {
            audit.write.write_id: audit for audit in cls.result.audits
        }
        cls.kinds = [
            (t.tick, t.kind, t.node, t.epoch)
            for t in cls.result.transitions
            if t.partition == "P"
        ]

    def test_migration_start_keeps_source_as_legal_owner(self):
        for tick in range(1, 6):
            report = self.slices[tick]
            self.assertEqual(report.legal_node, "A", msg="tick=%d" % tick)
            self.assertEqual(report.legal_epoch, 1, msg="tick=%d" % tick)

    def test_renewal_failure_and_lease_expiry_are_recorded(self):
        state = self.result.states["P"]
        self.assertEqual(state.renewal_failures, [5])
        self.assertEqual(state.expiry_ticks, [6])
        self.assertIn((5, "lease_renew_failed", "A", 1), self.kinds)
        self.assertIn((6, "lease_expired", "A", 1), self.kinds)
        self.assertIn((6, "migration_commit_failed", "B", 1), self.kinds)
        self.assertIn((6, "migration_aborted", "A", 1), self.kinds)

    def test_no_legal_writer_during_expired_window(self):
        expired = self.slices[6]
        self.assertEqual(expired.phase, "LEASE_EXPIRED")
        self.assertIsNone(expired.legal_node)
        self.assertIsNone(expired.legal_epoch)
        self.assertEqual(expired.data_version, 1)

    def test_backup_promotion_uses_new_epoch_and_fences_a(self):
        promoted = self.slices[7]
        self.assertEqual(promoted.phase, "PROMOTED")
        self.assertEqual(promoted.legal_node, "B")
        self.assertEqual(promoted.legal_epoch, 2)
        self.assertEqual(promoted.lease_expires_at, 13)
        self.assertIn((7, "backup_promoted", "B", 2), self.kinds)
        self.assertIn((7, "fence_pending", "A", 2), self.kinds)
        self.assertIn(
            (9, "fence_delivered_after_reconnect", "A", 2), self.kinds
        )
        state = self.result.states["P"]
        self.assertEqual(state.owner, "B")
        self.assertEqual(state.epoch, 2)
        self.assertEqual(state.pending_fence, {})
        self.assertIn("A", state.fenced_nodes)
        # Promotion happens after the old lease already expired: no unsafe
        # split-brain warning is expected.
        self.assertFalse(
            any("split-brain window" in note for note in self.result.notes)
        )

    def test_canonical_versions_skip_stale_recovered_write(self):
        expected_versions = {
            3: 1,  # w1 on A
            6: 1,  # expired slice still at v1
            7: 1,  # promotion without writes
            8: 2,  # w2 on B epoch 2
            9: 2,  # w3 stale rejected
            10: 3,  # w4 on B
        }
        for tick, version in expected_versions.items():
            self.assertEqual(self.slices[tick].data_version, version, tick)
        self.assertEqual(
            [a.write.write_id for a in self.result.accepted_writes()],
            ["w1", "w2", "w4"],
        )
        self.assertEqual(
            [a.assigned_version for a in self.result.accepted_writes()],
            [1, 2, 3],
        )

    def test_stale_write_from_recovered_a_is_conflicting(self):
        w3 = self.audits["w3"]
        self.assertFalse(w3.legal)
        self.assertIn(Violation.WRONG_OWNER.value, w3.violations)
        self.assertIn(Violation.EPOCH_FENCED.value, w3.violations)
        stale = [
            c for c in self.result.conflicting_writes
            if c.kind == ConflictKind.STALE_FENCED_WRITE.value
        ]
        self.assertEqual([c.write_ids for c in stale], [["w3"]])
        # w2 (base 1 on B) and w3 (base 1 on A) form a detected fork too.
        self.assertTrue(self.result.has_split_brain("P"))
        forks = [
            c for c in self.result.conflicting_writes
            if c.kind == ConflictKind.SPLIT_BRAIN_FORK.value
        ]
        self.assertEqual(len(forks), 1)
        self.assertEqual(forks[0].detail["base_version"], 1)
        self.assertEqual(forks[0].write_ids, ["w2", "w3"])

    def test_backup_checkpoint_recorded(self):
        state = self.result.states["P"]
        self.assertEqual(state.backup_versions.get("B"), 1)
        self.assertIn((3, "backup_catchup", "B", 1), self.kinds)

    def test_recovery_order_waits_for_expiry_then_promotes(self):
        codes = [step.code for step in self.result.recovery_order]
        position = {code: index for index, code in enumerate(codes)}
        for code in (
            RecoveryCode.OBSERVE_FAULT.value,
            RecoveryCode.FREEZE_WRITE_PATH.value,
            RecoveryCode.WAIT_LEASE_EXPIRY.value,
            RecoveryCode.FENCE_OLD_OWNER.value,
            RecoveryCode.PROMOTE_BACKUP.value,
            RecoveryCode.REJECT_STALE_WRITES.value,
            RecoveryCode.RECONCILE_VERSION.value,
            RecoveryCode.REBUILD_OLD_OWNER_AS_BACKUP.value,
            RecoveryCode.UPDATE_CLIENT_ROUTING.value,
            RecoveryCode.RESUME_WRITES.value,
        ):
            self.assertIn(code, codes)
        self.assertLess(
            position[RecoveryCode.OBSERVE_FAULT.value],
            position[RecoveryCode.WAIT_LEASE_EXPIRY.value],
        )
        self.assertLess(
            position[RecoveryCode.WAIT_LEASE_EXPIRY.value],
            position[RecoveryCode.FENCE_OLD_OWNER.value],
        )
        self.assertLess(
            position[RecoveryCode.FENCE_OLD_OWNER.value],
            position[RecoveryCode.PROMOTE_BACKUP.value],
        )
        self.assertLess(
            position[RecoveryCode.PROMOTE_BACKUP.value],
            position[RecoveryCode.REJECT_STALE_WRITES.value],
        )
        self.assertLess(
            position[RecoveryCode.RECONCILE_VERSION.value],
            position[RecoveryCode.REBUILD_OLD_OWNER_AS_BACKUP.value],
        )
        self.assertEqual(codes[-1], RecoveryCode.RESUME_WRITES.value)


if __name__ == "__main__":
    unittest.main(verbosity=2)
