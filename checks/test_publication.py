"""Check the report against the underlying DuckDB views."""
import unittest

import duckdb

from benchmark import benchmark
from pipeline import DB


class Publication(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.db = duckdb.connect(str(DB), read_only=True)
        cls.addClassCleanup(cls.db.close)

    def test_release_rules(self):
        self.assertEqual([row[1:] for row in benchmark(self.db)],
                         [(5, ["E"], []), (4, ["E"], ["F"]), (6, [], [])])

    def test_missing_store_stays_visible(self):
        west = self.db.execute("""
            select receipts, sales, control_sales, check_result
            from int_reconciliation
            where case_id='C' and step=0 and is_current and region='West'
        """).fetchall()
        self.assertEqual(west, [(0, 0, 130, "missing_file")])

    def test_hold_hides_attribution(self):
        held = self.db.execute("""
            select distinct published_cents, capture_effect, refund_effect
            from mart_incidents where decision='hold'
        """).fetchall()
        self.assertEqual(held, [(None, None, None)])

    def test_same_drop_different_causes(self):
        effects = self.db.execute("""
            select case_id, capture_effect, refund_effect from mart_net_payments
            where case_id in ('A','D') order by case_id
        """).fetchall()
        self.assertEqual(effects, [('A', -2_000_000, 0), ('D', 0, -2_000_000)])

    def test_partial_delivery_overlap(self):
        west = self.db.execute("""
            select sales, refunds, ignored_rows from int_reconciliation
            where case_id='E' and region='West' and is_current order by step
        """).fetchall()
        self.assertEqual(west, [(10, 10, 0), (210, 10, 20), (210, 10, 240)])

    def test_latest_checkpoint(self):
        published = self.db.execute("""
            select case_id, step, net_payment_cents from mart_net_payments order by case_id
        """).fetchall()
        self.assertEqual(published, [
            ('A', 2, 8_000_000), ('B', 2, 10_000_000), ('C', 2, 9_200_000),
            ('D', 2, 8_000_000), ('E', 2, 10_000_000), ('F', 2, 8_000_000),
        ])
