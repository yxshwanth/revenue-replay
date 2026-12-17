"""Adversarial checks on a throwaway copy of the compiled views."""
import tempfile
import shutil
import unittest
from pathlib import Path

import duckdb
from pipeline import DB, rows, ingest
from fixtures import generate, CURRENT, PRIOR


class Reconciliation(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        tempdb = Path(cls.temp.name) / DB.name
        shutil.copyfile(DB, tempdb)
        cls.db = duckdb.connect(str(tempdb))

    @classmethod
    def tearDownClass(cls):
        cls.db.close()
        cls.temp.cleanup()

    def setUp(self):
        self.db.execute("begin")
        self.addCleanup(self.db.execute, "rollback")

    def snapshot(self, case="A", step=0):
        return rows(self.db, "select * from mart_incidents where case_id=? and step=?", [case, step])[0]

    def test_source_control_missing(self):
        self.db.execute("delete from raw.control where case_id='A' and region='West' and day_key=?", [CURRENT])
        self.assertEqual(self.snapshot()["decision"], "hold")
        n = self.db.execute("select count(*) from mart_net_payments where case_id='A'").fetchone()[0]
        self.assertEqual(n, 0)

    def test_receipt_not_enough(self):
        self.assertEqual(self.snapshot("E")["arrived"], 5)
        self.assertEqual(self.snapshot("E")["decision"], "hold")
        self.assertEqual(self.snapshot("F")["decision"], "release")

    def test_incomplete_baseline(self):
        self.db.execute("delete from raw.receipt where day_key=? and region='North'", [PRIOR])
        self.assertIsNone(self.snapshot()["published_cents"])
        self.assertIsNone(self.snapshot()["capture_effect"])

    def test_cancelling_errors(self):
        # Adding one cent to a capture AND refund leaves net unchanged.
        self.db.execute("""update raw.payment set amount_cents=amount_cents+1 where case_id='A'
            and day_key=? and event_id in ('West-capture-000','West-refund-000')""", [CURRENT])
        self.assertEqual(self.snapshot()["observed_cents"], 8000000)
        self.assertEqual(self.snapshot()["decision"], "hold")

    def test_conflicting_retransmission_blocks_even_when_old_copy_was_good(self):
        self.db.execute("""update raw.payment set amount_cents=amount_cents+1
            where case_id='C' and batch=2 and event_id='West-capture-000'""")
        self.assertEqual(self.snapshot("C", 1)["published_cents"], 9200000)
        self.assertIsNone(self.snapshot("C", 2)["published_cents"])
        self.assertFalse(rows(self.db, "select * from mart_net_payments where case_id='C'"))

    def test_duplicate_is_idempotent(self):
        self.db.execute("insert into raw.payment select * from raw.payment where case_id='A'")
        self.assertEqual(self.snapshot()["ignored_rows"], 900)
        self.assertEqual(self.snapshot()["published_cents"], 8000000)

    def test_no_future_leakage(self):
        initial = self.snapshot("C")
        self.db.execute("delete from raw.payment where batch>0")
        self.db.execute("delete from raw.receipt where batch>0")
        self.assertEqual(self.snapshot("C"), initial)
        self.assertIsNone(self.snapshot("C", 2)["published_cents"])

    def test_schema_drift(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            generate(directory)
            (directory / f"A_{CURRENT}_East_0.csv").write_text("event_id,kind,amount_usd\n")
            with self.assertRaisesRegex(ValueError, "Unexpected schema"):
                ingest(self.db, directory)

    def test_multiple_recoveries(self):
        for case, net in [("B",10000000), ("C",9200000), ("E",10000000)]:
            self.assertIsNone(self.snapshot(case)["published_cents"])
            self.assertEqual(self.snapshot(case, 1)["published_cents"], net)
            self.assertEqual(self.snapshot(case, 2)["published_cents"], net)

    def test_documented_limit_identity_substitution(self):
        # Negative control. A different, unique ID with the same value, type and
        # region evades an aggregate register. An ID manifest would be required.
        self.db.execute("""update raw.payment set event_id='replacement-id'
            where case_id='A' and day_key=? and event_id='West-capture-000'""", [CURRENT])
        self.assertEqual(self.snapshot()["decision"], "release",
                         "If ID-level controls are added, update this documented limitation.")
