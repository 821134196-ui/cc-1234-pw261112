"""Tests for the PodCoordinator admission, snapshot and policy gates."""

import json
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


def small_topology(policy=ReactionPolicy.SHRINK_THREADS, cap=8000):
    coord = PodCoordinator(cap_mcpu=cap, policy=policy, now=0)
    coord.register_container("api", floor_mcpu=1000)
    coord.register_container("batch", floor_mcpu=1000)
    api = coord.register_pool(
        "api", "api.short", Phase.SHORT_BURST, PoolKind.ELASTIC_IMMEDIATE,
        min_workers=2, max_workers=8, share_mcpu=500, idle_timeout=10**9,
    )
    batch = coord.register_pool(
        "batch", "batch.long", Phase.LONG_STEADY, PoolKind.DRAIN_ONLY,
        min_workers=2, max_workers=6, share_mcpu=500, idle_timeout=None,
    )
    return coord, api, batch


def make_task(tid="T1", traffic="short", dur=2, arrival=0,
              container="api", pool="api.short"):
    return TaskRecord(TaskSpec(tid, traffic, arrival, dur), container, pool)


class CoordinatorAdmissionTests(unittest.TestCase):
    def test_registration_seeds_floor_workers_and_snapshot_views(self):
        coord, api, batch = small_topology()
        snap = coord.snapshot(now=0)
        self.assertEqual(api.alive_count, 2)
        self.assertEqual(batch.alive_count, 2)
        by_pool = {p.pool_id: p for p in snap.pools}
        self.assertEqual(by_pool["api.short"].alive, 2)
        self.assertEqual(by_pool["api.short"].loan_threads, 0)
        api_view = next(c for c in snap.containers if c.container == "api")
        self.assertEqual(api_view.floor_effective_mcpu, 1000)
        self.assertEqual(api_view.effective_quota_mcpu, 1000)
        self.assertEqual(snap.cap_mcpu, 8000)
        self.assertEqual(snap.loan_total_mcpu, 0)

    def test_task_starts_on_idle_floor_worker_and_completes(self):
        coord, api, _ = small_topology()
        rec = make_task(dur=2)
        result = coord.admit(rec, now=1)
        self.assertEqual(result.status, TaskStatus.RUNNING)
        self.assertEqual(rec.status, TaskStatus.RUNNING)
        self.assertEqual(rec.started_at, 1)
        coord.advance(now=2)
        self.assertEqual(rec.status, TaskStatus.RUNNING)  # remaining 1
        coord.advance(now=3)
        self.assertEqual(rec.status, TaskStatus.COMPLETED)
        self.assertEqual(rec.completed_at, 3)
        self.assertEqual(rec.latency_ticks, 3)  # arrival 0 -> completion 3

    def test_burst_grows_loan_workers_and_effective_quota_follows(self):
        coord, api, _ = small_topology()
        # Two seeded floor workers; four simultaneous tasks -> 2 start on
        # floor, 2 more require borrowed workers (500 mCPU each).
        records = [make_task(f"T{i}", dur=10) for i in range(4)]
        for r in records:
            out = coord.admit(r, now=1)
            self.assertEqual(out.status, TaskStatus.RUNNING, out.block)
        self.assertEqual(api.running_count, 4)
        self.assertEqual(len(api.loan_workers), 2)
        snap = coord.snapshot(now=1)
        api_view = next(c for c in snap.containers if c.container == "api")
        self.assertEqual(api_view.loan_held_mcpu, 1000)
        self.assertEqual(api_view.effective_quota_mcpu, 2000)  # floor 1000 + loan 1000
        self.assertEqual(snap.loan_total_mcpu, 1000)
        # Ledger identity: cap - floors - loans == free.
        self.assertEqual(snap.ledger_free_mcpu, 8000 - 2000 - 1000)

    def test_unknown_pool_is_rejected_with_reason(self):
        coord, _, _ = small_topology()
        rec = make_task(pool="nope")
        out = coord.admit(rec, now=1)
        self.assertEqual(out.status, TaskStatus.REJECTED)
        self.assertEqual(out.block.code, BlockCode.UNKNOWN_POOL)
        self.assertEqual(rec.reject.code, BlockCode.UNKNOWN_POOL)

    def test_queueing_when_at_target_in_shrink_mode(self):
        coord, api, _ = small_topology(policy=ReactionPolicy.SHRINK_THREADS)
        # Cut to cap 3000: floors sum 2000; the fair planner derives a target
        # of 3 workers per pool (2 floor + 1 shared elastic slot).
        decision = coord.apply_quota_change(3000, now=10)
        target = decision.targets["api.short"]
        self.assertEqual(target, 3)
        # Occupy every target worker with long tasks (the 3rd triggers one
        # loan-funded growth up to the ceiling).
        for i in range(target):
            r = make_task(f"R{i}", dur=100)
            out = coord.admit(r, now=11)
            self.assertEqual(out.status, TaskStatus.RUNNING, out.block)
        self.assertEqual(api.running_count, target)
        # The next task cannot start or grow past the ceiling -> queued.
        q = make_task("Q1", dur=5)
        out = coord.admit(q, now=11)
        self.assertEqual(out.status, TaskStatus.QUEUED)
        self.assertEqual(api.queued_count, 1)
        # Advance the long tasks to completion; the queue then drains.
        for t in range(12, 112):
            coord.advance(now=t)
        coord.dispatch_queued(now=112)
        self.assertEqual(q.status, TaskStatus.RUNNING)

    def test_reject_policy_gate_rejects_beyond_budget(self):
        coord, api, _ = small_topology(policy=ReactionPolicy.REJECT_NEW)
        # Pre-cut burst grows the pool to 6 alive (2 floor + 4 loan).
        for i in range(6):
            r = make_task(f"B{i}", dur=100)
            out = coord.admit(r, now=1)
            self.assertEqual(out.status, TaskStatus.RUNNING)
        self.assertEqual(api.alive_count, 6)
        # Cut to 3000 -> budget 2 per pool; no resize happens.
        coord.apply_quota_change(3000, now=10)
        self.assertEqual(api.alive_count, 6)  # threads retained
        # Existing six long tasks keep running (transient over budget); new
        # admissions are rejected with the budget reason.
        rejected = make_task("NEW1", dur=1)
        out = coord.admit(rejected, now=11)
        self.assertEqual(out.status, TaskStatus.REJECTED)
        self.assertEqual(out.block.code, BlockCode.QUOTA_BUDGET_EXHAUSTED)
        self.assertEqual(rejected.reject.code, BlockCode.QUOTA_BUDGET_EXHAUSTED)
        # After in-flight tasks complete, running drops below budget and a
        # new task can use a retained idle worker.
        for t in range(12, 112):
            coord.advance(now=t)
        coord.reconcile(now=112)
        later = make_task("NEW2", dur=1)
        out2 = coord.admit(later, now=112)
        self.assertIn(out2.status, (TaskStatus.RUNNING, TaskStatus.QUEUED))

    def test_snapshot_is_json_serializable(self):
        coord, _, _ = small_topology()
        coord.apply_quota_change(5000, now=5)
        snap = coord.snapshot(now=5)
        payload = snap.to_dict()
        json.dumps(payload)  # must not raise


if __name__ == "__main__":
    unittest.main()
