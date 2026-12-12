"""审批台服务 / SQLite 旧票只读测试。"""

import sqlite3
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from metro.approval.db import ApprovalDB  # noqa: E402
from metro.approval.seed import (  # noqa: E402
    AREA_A,
    FEEDER_F1,
    FEEDER_F2,
    NEW_INSULATION_DROP,
    NEW_SHORT,
    OLD_NORMAL,
    ingest_waveform,
    seed_topology,
)
from metro.approval.service import (  # noqa: E402
    APPROVED,
    FAULT_LOCK,
    GROUND_LOCKED,
    QUOTA_DEFER,
    evaluate,
    issue_ticket,
)


class TestApprovalScenarios(unittest.TestCase):
    def setUp(self):
        self.db = ApprovalDB(":memory:")
        seed_topology(self.db)
        self.rid_old = ingest_waveform(self.db, FEEDER_F1, OLD_NORMAL)

    def tearDown(self):
        self.db.close()

    def test_baseline_approved_and_ticket_snapshot(self):
        r = evaluate(self.db, FEEDER_F1)
        self.assertEqual(r.decision, APPROVED)
        self.assertEqual(r.version, 1)
        t = issue_ticket(self.db, "OP-T-1", FEEDER_F1, recording_id=self.rid_old)
        self.assertEqual(t["decision"], APPROVED)
        self.assertEqual(t["version"], 1)
        self.assertAlmostEqual(t["peak_current_a"], 772.0, delta=15)

    def test_short_circuit_flips_to_fault(self):
        rid = ingest_waveform(self.db, FEEDER_F1, NEW_SHORT)
        r = evaluate(self.db, FEEDER_F1)
        self.assertEqual(r.decision, FAULT_LOCK)
        self.assertGreaterEqual(r.peak_current_a, 1500)
        t = issue_ticket(self.db, "OP-T-2", FEEDER_F1, recording_id=rid)
        self.assertEqual((t["decision"], t["version"]), (FAULT_LOCK, 2))

    def test_insulation_drop_fault(self):
        ingest_waveform(self.db, FEEDER_F1, NEW_INSULATION_DROP)
        r = evaluate(self.db, FEEDER_F1)
        self.assertEqual(r.decision, FAULT_LOCK)
        self.assertLess(r.insulation_mohm, 1.0)

    def test_ground_lock_alone_blocks_normal_old_recording(self):
        self.db.set_ground_lock(FEEDER_F1, True, "G-1")
        r = evaluate(self.db, FEEDER_F1,
                     recording=self.db.get_recording(self.rid_old))
        self.assertEqual(r.decision, GROUND_LOCKED)
        t = issue_ticket(self.db, "OP-T-3", FEEDER_F1, recording_id=self.rid_old)
        self.assertEqual(t["decision"], GROUND_LOCKED)
        self.assertEqual(t["ground_locked"], 1)
        self.assertEqual(t["version"], 1)

    def test_quota_exhaustion_defers(self):
        self.db.set_quota_used(AREA_A, 12000.0)
        r = evaluate(self.db, FEEDER_F1,
                     recording=self.db.get_recording(self.rid_old))
        self.assertEqual(r.decision, QUOTA_DEFER)

    def test_neighbor_feeder_independent(self):
        self.db.set_ground_lock(FEEDER_F1, True)
        self.db.set_quota_used(AREA_A, 12000.0)
        r2 = evaluate(self.db, FEEDER_F2)
        self.assertEqual(r2.decision, APPROVED)

    def test_priority_fault_over_local_conditions(self):
        ingest_waveform(self.db, FEEDER_F1, NEW_SHORT)
        self.db.set_ground_lock(FEEDER_F1, True)
        self.db.set_quota_used(AREA_A, 12000.0)
        self.assertEqual(evaluate(self.db, FEEDER_F1).decision, FAULT_LOCK)

    def test_old_ticket_immutable_by_trigger(self):
        issue_ticket(self.db, "OP-OLD", FEEDER_F1, recording_id=self.rid_old)
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.execute_raw(
                "UPDATE tickets SET decision='FAULT_LOCK' WHERE ticket_no='OP-OLD'"
            )
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.execute_raw("DELETE FROM tickets WHERE ticket_no='OP-OLD'")
        row = self.db.get_ticket("OP-OLD")
        self.assertEqual((row["decision"], row["version"]), (APPROVED, 1))

    def test_ticket_number_reuse_rejected(self):
        issue_ticket(self.db, "OP-DUP", FEEDER_F1, recording_id=self.rid_old)
        with self.assertRaises(ValueError):
            issue_ticket(self.db, "OP-DUP", FEEDER_F1, recording_id=self.rid_old)

    def test_missing_recording_blocks_safely(self):
        db = ApprovalDB(":memory:")
        db.upsert_area("A", "片区", 100, 0)
        db.assign_feeder_area("F9", "A")
        db.set_ground_lock("F9", False)
        r = evaluate(db, "F9")
        self.assertEqual(r.decision, "NO_RECORD")
        db.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
