"""Tests for immediate vs drain shrink classification and floor protection."""

import unittest

from cpu_coord import (
    BlockCode,
    Phase,
    PoolKind,
    PodCoordinator,
    ReactionPolicy,
    TaskRecord,
    TaskSpec,
    TaskStatus,
)


def make_coord(cap=12000, policy=ReactionPolicy.SHRINK_THREADS):
    # Floors sum to 6000; share=1000, so up to 6 loan threads fit in slack
    # (6000 mCPU) — tests spawn 3-4 borrowed workers without budget errors.
    coord = PodCoordinator(cap_mcpu=cap, policy=policy, now=0)
    coord.register_container("web", floor_mcpu=3000)
    coord.register_container("etl", floor_mcpu=3000)
    web = coord.register_pool(
        "web", "web.short", Phase.SHORT_BURST, PoolKind.ELASTIC_IMMEDIATE,
        min_workers=3, max_workers=12, share_mcpu=1000, idle_timeout=10**9,
    )
    etl = coord.register_pool(
        "etl", "etl.long", Phase.LONG_STEADY, PoolKind.DRAIN_ONLY,
        min_workers=3, max_workers=8, share_mcpu=1000, idle_timeout=None,
    )
    return coord, web, etl


def rec(tid, traffic, dur, container, pool):
    return TaskRecord(TaskSpec(tid, traffic, 0, dur), container, pool)


class ImmediateShrinkTests(unittest.TestCase):
    def test_idle_borrowed_threads_retired_immediately_and_loans_released(self):
        coord, web, _ = make_coord()
        # 3 floor threads seeded; add 3 borrowed threads; all idle.
        loans = []
        for _ in range(3):
            w, block = coord.spawn_worker(web, now=1)
            self.assertIsNotNone(w, block)
            loans.append(w)
        self.assertEqual(web.alive_count, 6)
        self.assertEqual(coord.ledger.loan_total, 3000)

        action = web.resize_to(target=3, now=2)
        self.assertEqual(action.immediate_retired, 3)
        self.assertEqual(action.deferred, 0)
        self.assertEqual(action.immediate_floor, 0)  # floor threads protected
        self.assertEqual(web.alive_count, 3)
        self.assertEqual(len(web.idle_workers), 3)
        # The retired threads were exactly the loan-funded ones.
        self.assertEqual({w.loan_id for w in web.alive_workers}, {None})
        # Exit hook released the pinned loans synchronously.
        self.assertEqual(coord.ledger.loan_total, 0)
        self.assertTrue(any(b.code is BlockCode.SHRINK_IMMEDIATE for b in action.blocks))

    def test_loan_workers_removed_before_idle_floor_workers(self):
        coord, web, _ = make_coord()
        # Add two borrowed workers. Drive one floor worker... all stay idle,
        # but worker list order puts floor first; selection must prefer loans.
        for _ in range(2):
            w, block = coord.spawn_worker(web, now=1)
            self.assertIsNotNone(w, block)
        action = web.resize_to(target=3, now=2)
        self.assertEqual(action.immediate_retired, 2)
        self.assertEqual(action.immediate_floor, 0)
        self.assertEqual(web.alive_count, 3)
        self.assertTrue(all(w.loan_id is None for w in web.alive_workers))

    def test_repeated_resize_is_idempotent(self):
        coord, web, _ = make_coord()
        for _ in range(4):
            w, _ = coord.spawn_worker(web, now=1)
            self.assertIsNotNone(w)
        a1 = web.resize_to(3, now=2)
        a2 = web.resize_to(3, now=3)
        self.assertEqual(a1.immediate_retired, 4)
        self.assertEqual(a2.immediate_retired, 0)
        self.assertEqual(a2.deferred, 0)
        self.assertEqual(web.alive_count, 3)


class DrainShrinkTests(unittest.TestCase):
    def test_busy_workers_marked_and_drain_only_after_task_completion(self):
        coord, _, etl = make_coord()
        for _ in range(3):  # 3 extra borrowed long workers -> 6 alive
            w, block = coord.spawn_worker(etl, now=1)
            self.assertIsNotNone(w, block)
        # Occupy all six workers with 40-tick long tasks.
        for i in range(6):
            r = rec(f"E{i}", "long", 40, "etl", "etl.long")
            out = coord.admit(r, now=1)
            self.assertTrue(out.accepted)
        self.assertEqual(etl.running_count, 6)
        loans_before = coord.ledger.loan_total
        self.assertEqual(loans_before, 3000)

        action = etl.resize_to(target=3, now=10)
        self.assertEqual(action.immediate_retired, 0)
        self.assertEqual(action.deferred, 3)
        self.assertEqual(action.deferred_floor, 0)
        self.assertEqual(etl.pending_exit_count, 3)
        self.assertEqual(etl.alive_count, 6)  # nothing killed mid-task
        self.assertEqual(coord.ledger.loan_total, 3000)  # still pinned
        drain_blocks = [b for b in action.blocks if b.code is BlockCode.SHRINK_DRAIN_PENDING]
        self.assertEqual(len(drain_blocks), 1)
        self.assertIsNotNone(drain_blocks[0].details["eta_ticks"])

        # Advance 40 ticks: tasks complete; marked workers exit and release
        # loans; unmarked floor workers return to idle.
        for t in range(11, 51):
            etl.advance(now=t)
        self.assertEqual(etl.alive_count, 3)
        self.assertEqual(etl.pending_exit_count, 0)
        self.assertEqual(coord.ledger.loan_total, 0)
        self.assertEqual(len(etl.running_workers), 0)
        self.assertEqual(len(etl.idle_workers), 3)

    def test_mixed_idle_and_busy_classification(self):
        coord, web, _ = make_coord()
        for _ in range(4):  # 7 alive total
            w, _ = coord.spawn_worker(web, now=1)
            self.assertIsNotNone(w)
        # Start short tasks on 3 workers (make them busy with long-ish dur).
        for i in range(3):
            r = rec(f"S{i}", "short", 30, "web", "web.short")
            coord.admit(r, now=1)
        self.assertEqual(web.running_count, 3)
        self.assertEqual(web.idle_count, 4)

        action = web.resize_to(target=3, now=5)
        # excess = 7-3 = 4: four idle loan workers retired immediately;
        # the three busy workers are floor... wait: busy assignment order
        # picks earliest idle workers = the 3 seeded floor workers.
        self.assertEqual(action.immediate_retired, 4)
        self.assertEqual(action.deferred, 0)
        self.assertEqual(action.immediate_floor, 0)
        self.assertEqual(web.alive_count, 3)
        self.assertEqual(web.running_count, 3)  # floor tasks still running

    def test_coordinator_quota_change_produces_decision_and_reasons(self):
        coord, web, etl = make_coord()
        for pool in (web, etl):
            for _ in range(3):
                w, _ = coord.spawn_worker(pool, now=1)
                self.assertIsNotNone(w)
        # Cut exactly to the sum of requested floors (3000 + 3000).
        decision = coord.apply_quota_change(6000, now=20)
        self.assertEqual(decision.old_cap_mcpu, 12000)
        self.assertEqual(decision.cap_mcpu, 6000)
        # Planner targets the floor-funded minimum (all elastic slots vanish).
        self.assertEqual(decision.targets["web.short"], 3)
        self.assertEqual(decision.targets["etl.long"], 3)
        codes = {b.code for b in decision.blocks}
        self.assertIn(BlockCode.SHRINK_IMMEDIATE, codes)
        # All six borrowed idle threads are retired synchronously; loans gone
        # and the ledger is exactly at the new cap -> converged.
        self.assertEqual(coord.ledger.loan_total, 0)
        snap = coord.snapshot(now=20)
        self.assertTrue(snap.converged)
        self.assertEqual(len(snap.pools), 2)
        self.assertTrue(all(p.alive == p.min_workers == 3 for p in snap.pools))


if __name__ == "__main__":
    unittest.main()
