"""Tests for the quota ledger: floors, thread-pinned loans, headroom rules."""

import unittest

from cpu_coord import BlockCode, LoanState, QuotaLedger


class LedgerAccountingTests(unittest.TestCase):
    def setUp(self) -> None:
        self.ledger = QuotaLedger(cap_mcpu=8000)
        self.ledger.register_floor("web", 2000)
        self.ledger.register_floor("etl", 2000)

    def test_floor_identity_and_initial_free(self) -> None:
        self.assertEqual(self.ledger.floor_total, 4000)
        totals = self.ledger.totals()
        self.assertEqual(totals["ledger_free_mcpu"], 4000)
        self.assertEqual(totals["overcommit_mcpu"], 0)

    def test_loan_grant_is_pinned_to_thread_and_released_on_exit(self) -> None:
        out = self.ledger.try_grant_loan("web", "web.short", thread_id=7,
                                        amount_mcpu=3000, now=0)
        self.assertTrue(out.ok, out.block)
        loan = out.loan
        self.assertEqual(loan.state, LoanState.ACTIVE)
        self.assertEqual(self.ledger.loan_total, 3000)
        self.assertEqual(self.ledger.totals()["ledger_free_mcpu"], 1000)

        # A task finishing does not release anything at ledger level; the
        # release API is only the thread-exit hook.
        self.assertIsNotNone(self.ledger.loan_for_thread(7))

        # Duplicate thread ids are rejected.
        dup = self.ledger.try_grant_loan("web", "p", thread_id=7,
                                         amount_mcpu=500, now=1)
        self.assertFalse(dup.ok)
        self.assertEqual(dup.block.code, BlockCode.INVALID_QUOTA)

        # Capacity beyond the non-floor part of the cap is rejected.
        over = self.ledger.try_grant_loan("etl", "etl.long", thread_id=8,
                                         amount_mcpu=2000, now=1)
        self.assertFalse(over.ok)
        self.assertEqual(over.block.code, BlockCode.NO_FREE_QUOTA)
        self.assertIn("holding_loans", over.block.details)

        released = self.ledger.release_thread(7, now=5)
        self.assertIsNotNone(released)
        self.assertEqual(released.loan_id, loan.loan_id)
        self.assertEqual(released.state, LoanState.RELEASED)
        self.assertEqual(released.released_at, 5)
        self.assertEqual(self.ledger.loan_total, 0)
        # Releasing twice is a no-op, not an error.
        self.assertIsNone(self.ledger.release_thread(7, now=6))

    def test_floor_increase_blocked_while_loans_encumber_quota(self) -> None:
        # 3000 mCPU borrowed by web's live threads; without loans the floor
        # headroom is 4000, with loans only 1000.
        self.ledger.try_grant_loan("web", "web.short", 101, 1500, now=0)
        self.ledger.try_grant_loan("web", "web.short", 102, 1500, now=0)

        denied = self.ledger.try_increase_floor("etl", 3000, now=1)
        self.assertFalse(denied.ok)
        self.assertEqual(denied.block.code, BlockCode.LOAN_ENCUMBERED)
        enc = denied.block.details["encumbering_loans"]
        self.assertEqual({l["thread_id"] for l in enc}, {101, 102})

        # A request that exceeds even the unborrowed headroom gets the other code.
        deep = self.ledger.try_increase_floor("etl", 5000, now=1)
        self.assertFalse(deep.ok)
        self.assertEqual(deep.block.code, BlockCode.FLOOR_HEADROOM_INSUFFICIENT)

        # Threads exit -> quota becomes countable as floor.
        self.ledger.release_thread(101, now=2)
        self.ledger.release_thread(102, now=2)
        ok = self.ledger.try_increase_floor("etl", 3000, now=3)
        self.assertTrue(ok.ok, ok.block)
        self.assertEqual(self.ledger.floor("etl"), 5000)
        self.assertLessEqual(self.ledger.floor_total, self.ledger.cap_mcpu)

    def test_cap_decrease_reports_transient_overcommit(self) -> None:
        self.ledger.try_grant_loan("web", "p", 1, 3000, now=0)
        self.ledger.set_cap(4000)  # floors alone already sum to 4000
        totals = self.ledger.totals()
        self.assertEqual(totals["committed_mcpu"], 7000)
        self.assertEqual(totals["overcommit_mcpu"], 3000)
        self.assertEqual(totals["ledger_free_mcpu"], -3000)

    def test_invalid_amounts_and_cap(self) -> None:
        with self.assertRaises(ValueError):
            QuotaLedger(-1)
        bad = self.ledger.try_grant_loan("a", "p", 1, 0, 0)
        self.assertFalse(bad.ok)
        self.assertEqual(bad.block.code, BlockCode.INVALID_QUOTA)


if __name__ == "__main__":
    unittest.main()
