"""Real-thread integration: the loan is released from the thread's exit path,
so a parked-but-alive borrowed thread keeps quota encumbered."""

import threading
import unittest

from cpu_coord import BlockCode, PodCoordinator, ReactionPolicy
from cpu_coord.real_pool import BorrowedThread


class RealThreadLoanLifecycleTests(unittest.TestCase):
    def _coord(self):
        coord = PodCoordinator(cap_mcpu=8000,
                               policy=ReactionPolicy.SHRINK_THREADS, now=0)
        coord.register_container("web", floor_mcpu=2000)
        coord.register_container("etl", floor_mcpu=2000)
        return coord

    def test_loan_pinned_until_real_thread_exits(self):
        coord = self._coord()
        release = threading.Event()
        entered = threading.Event()

        def worker_body():
            entered.set()
            # Simulate a long-idle borrowed worker: its task is done but the
            # thread is still parked in the pool.
            release.wait(timeout=10)

        bt = BorrowedThread(coord, "web", "web.short", 3000, worker_body)
        bt.start()
        self.assertTrue(bt.started.wait(timeout=5), "loan grant never completed")
        self.assertIsNone(bt.loan_denied_block)
        self.assertIsNotNone(bt.loan)
        self.assertTrue(entered.wait(timeout=5))

        ident = bt.ident
        self.assertIsNotNone(ident)
        # The thread is alive and parked; its loan is active in the ledger.
        self.assertTrue(bt.is_alive)
        self.assertIsNotNone(coord.ledger.loan_for_thread(ident))
        self.assertEqual(coord.ledger.loan_total, 3000)

        # Booking 3000 mCPU as etl's floor must be blocked by the pin.
        denied = coord.request_floor_increase("etl", 3000, now=1)
        self.assertFalse(denied.ok)
        self.assertEqual(denied.block.code, BlockCode.LOAN_ENCUMBERED)
        enc = denied.block.details["encumbering_loans"]
        self.assertEqual([l["thread_id"] for l in enc], [ident])

        # Let the borrowed thread exit; its finally hook releases the loan.
        release.set()
        bt.join(timeout=5)
        self.assertFalse(bt.is_alive, "borrowed thread did not exit")
        self.assertIsNone(coord.ledger.loan_for_thread(ident))
        self.assertEqual(coord.ledger.loan_total, 0)

        # Now the same floor grant is valid.
        ok = coord.request_floor_increase("etl", 3000, now=2)
        self.assertTrue(ok.ok, ok.block)
        self.assertEqual(coord.ledger.floor("etl"), 5000)
        self.assertLessEqual(coord.ledger.floor_total, coord.ledger.cap_mcpu)

    def test_loan_denied_thread_exits_cleanly_without_release(self):
        coord = self._coord()
        # Floors reserve 4000; only 4000 slack exists, so a 5000 mCPU loan
        # cannot be granted even before any other loans.
        bt = BorrowedThread(coord, "web", "web.short", 5000, lambda: None)
        bt.start()
        self.assertTrue(bt.started.wait(timeout=5))
        bt.join(timeout=5)
        self.assertFalse(bt.is_alive)
        self.assertIsNone(bt.loan)
        self.assertIsNotNone(bt.loan_denied_block)
        self.assertEqual(bt.loan_denied_block.code, BlockCode.NO_FREE_QUOTA)
        self.assertEqual(coord.ledger.loan_total, 0)


if __name__ == "__main__":
    unittest.main()
