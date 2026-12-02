"""End-to-end simulation tests: determinism, accounting invariants, comparison."""

import unittest

from cpu_coord import (
    ReactionPolicy,
    SimConfig,
    compare_policies,
    generate_trace,
    run_simulation,
)
from cpu_coord.simulate import build_coordinator, container_for_traffic
from cpu_coord.model import TaskRecord, TaskStatus


def fast_config() -> SimConfig:
    return SimConfig(
        seed=42,
        horizon=140,
        cut_at=50,
        drain_max_ticks=5000,
        cap_initial_mcpu=8000,
        cap_after_mcpu=5000,
        short_rate_per_tick=1.6,
        long_rate_per_tick=0.12,
        short_duration=(1, 4),
        long_duration=(18, 40),
        short_idle_timeout=6,
        long_idle_timeout=None,
    )


def stress_config() -> SimConfig:
    """Cut that lands while both pools are saturated and over-grown.

    The long class is deliberately overload-driven so the reject policy sheds
    a large share of long arrivals against its small post-cut budget, while
    the shrink policy marks busy borrowed threads for drain.  Disabling the
    short idle timeout keeps pre-cut borrowed threads alive so the reject
    run ends with loans still pinned (the lifecycle contrast under test).
    """
    return SimConfig(
        seed=7,
        horizon=120,
        cut_at=40,
        drain_max_ticks=3000,
        cap_initial_mcpu=8000,
        cap_after_mcpu=4500,
        api_floor_mcpu=1500,
        batch_floor_mcpu=1500,
        short_share_mcpu=500,
        long_share_mcpu=500,
        short_min_workers=3,
        short_max_workers=12,
        long_min_workers=3,
        long_max_workers=10,
        short_rate_per_tick=2.2,
        long_rate_per_tick=0.5,
        short_duration=(1, 3),
        long_duration=(25, 50),
        short_idle_timeout=10**9,
        long_idle_timeout=None,
    )


class SimulationComparisonTests(unittest.TestCase):
    def test_trace_is_deterministic(self):
        cfg = fast_config()
        a = generate_trace(cfg)
        b = generate_trace(cfg)
        self.assertEqual([s.__dict__ for s in a], [s.__dict__ for s in b])

    def test_all_policies_run_and_finish(self):
        cfg = fast_config()
        trace = generate_trace(cfg)
        results = compare_policies(cfg, trace)
        self.assertEqual(set(results), {"baseline", "shrink", "reject"})
        for name, result in results.items():
            self.assertTrue(result.drained, f"{name} did not drain")
            statuses = {r.status for r in result.records}
            self.assertNotIn(TaskStatus.PENDING, statuses)
            summary = result.to_summary()
            self.assertIn("short", summary["class_metrics"])
            self.assertIn("long", summary["class_metrics"])

    def test_policy_contrast_direction(self):
        cfg = stress_config()
        trace = generate_trace(cfg)
        results = compare_policies(cfg, trace)
        shrink = results["shrink"]
        reject = results["reject"]

        sm = shrink.to_summary()["class_metrics"]
        rm = reject.to_summary()["class_metrics"]

        # Shrink never rejects tasks (it queues instead).
        self.assertEqual(sm["short"]["rejected"], 0)
        self.assertEqual(sm["long"]["rejected"], 0)
        self.assertEqual(sm["short"]["completed"], sm["short"]["arrivals"])
        self.assertEqual(sm["long"]["completed"], sm["long"]["arrivals"])

        # Reject sheds load explicitly on both classes, all via the budget gate
        # (the retained warm threads never grow the pool).
        self.assertGreater(rm["short"]["rejected"], 0)
        self.assertGreater(rm["long"]["rejected"], 0)
        self.assertEqual(
            set(rm["short"]["reject_reasons"]) | set(rm["long"]["reject_reasons"]),
            {"quota_budget_exhausted"},
        )
        self.assertGreaterEqual(rm["long"]["rejection_rate"], 0.5)

        # Admitted tasks under reject keep low latency (warm retained threads),
        # while shrink queues the cut-time backlog.
        self.assertLess(rm["short"]["latency_ticks"]["mean"],
                        sm["short"]["latency_ticks"]["mean"])
        self.assertGreater(sm["long"]["queue_wait_ticks"]["mean"],
                            rm["long"]["queue_wait_ticks"]["mean"])

        # Shrink restores accounting convergence once drained threads exit;
        # reject keeps every borrowed thread alive -> loans stay pinned and
        # the ledger never converges to the new cap.
        sa = shrink.to_summary()["accounting"]
        ra = reject.to_summary()["accounting"]
        self.assertTrue(sa["snapshot_converged"])
        self.assertIsNotNone(sa["accounting_converge_tick"])
        self.assertFalse(ra["snapshot_converged"])
        self.assertIsNone(ra["accounting_converge_tick"])
        self.assertGreater(ra["loan_total_at_end_mcpu"],
                           sa["loan_total_at_end_mcpu"])
        self.assertIn("cap_transient_overcommit", ra["active_block_codes_at_end"])

        # The shrink decision classified both pools and protected floors.
        decision = shrink.cut_decision
        self.assertEqual(decision.targets, {"api.short": 4, "batch.long": 4})
        by_pool = {a.pool_id: a for a in decision.actions}
        self.assertGreater(by_pool["api.short"].immediate_retired, 0)
        self.assertGreater(by_pool["batch.long"].deferred, 0)
        self.assertEqual(by_pool["api.short"].immediate_floor, 0)
        self.assertEqual(by_pool["batch.long"].deferred_floor, 0)

    def test_summary_is_json_friendly(self):
        import json
        cfg = fast_config()
        result = run_simulation(generate_trace(cfg), cfg, ReactionPolicy.SHRINK_THREADS)
        json.dumps(result.to_summary())


class PerTickAccountingInvariantTests(unittest.TestCase):
    def test_loans_always_match_alive_loan_workers_and_floors_protected(self):
        cfg = fast_config()
        trace = generate_trace(cfg)
        coord = build_coordinator(cfg, ReactionPolicy.SHRINK_THREADS)
        records = {
            s.task_id: TaskRecord(s, *container_for_traffic(cfg, s.traffic))
            for s in trace
        }
        idx = 0
        for t in range(cfg.horizon + 1):
            coord.now = t
            if t == cfg.cut_at:
                coord.apply_quota_change(cfg.cap_after_mcpu, t,
                                         policy=ReactionPolicy.SHRINK_THREADS)
            coord.advance(t)
            coord.reconcile(t)
            while idx < len(trace) and trace[idx].arrival <= t:
                spec = trace[idx]
                idx += 1
                coord.admit(records[spec.task_id], t)
            coord.dispatch_queued(t)

            # Every active ledger loan is backed by exactly one alive worker.
            alive_loan_threads = {
                w.thread_id: pool.share_mcpu
                for pool in coord.pools.values()
                for w in pool.loan_workers
            }
            ledger_loan_threads = {
                l.thread_id: l.amount_mcpu
                for l in coord.ledger.active_loans
            }
            self.assertEqual(set(alive_loan_threads), set(ledger_loan_threads),
                             f"loan/worker mismatch at tick {t}")
            for tid, amount in alive_loan_threads.items():
                self.assertEqual(ledger_loan_threads[tid], amount)
            self.assertEqual(coord.ledger.loan_total,
                             sum(alive_loan_threads.values()))

            # Floor-funded baseline threads are never removed by shrink.
            for pool in coord.pools.values():
                floor_alive = [w for w in pool.alive_workers if w.loan_id is None]
                self.assertGreaterEqual(len(floor_alive), pool.min_workers,
                                        f"floor workers touched at tick {t} "
                                        f"in {pool.pool_id}")


if __name__ == "__main__":
    unittest.main()
