"""Time-stepped simulation of the coordinator under the shared trace.

The same :class:`~cpu_coord.trace.TaskSpec` trace is replayed for every
reaction policy; only the coordinator's post-cut behaviour differs.  The
runner drives the virtual clock, records per-task lifecycles and per-tick
accounting series, and computes the metrics used by the comparison report.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Optional

from .coordinator import PodCoordinator
from .model import (
    ReactionPolicy,
    TaskRecord,
    TaskStatus,
)
from .trace import SimConfig, TaskSpec, generate_trace


# ---------------------------------------------------------------------------
# Construction
# ---------------------------------------------------------------------------

def build_coordinator(config: SimConfig, policy: ReactionPolicy,
                      now: int = 0) -> PodCoordinator:
    """Create the Pod topology described by ``config``."""
    coord = PodCoordinator(cap_mcpu=config.cap_initial_mcpu, policy=policy, now=now)
    coord.register_container("api", config.api_floor_mcpu)
    coord.register_container("batch", config.batch_floor_mcpu)
    coord.register_pool(
        "api", config.short_pool_id,
        phase="short_burst",
        kind="elastic_immediate",
        min_workers=config.short_min_workers,
        max_workers=config.short_max_workers,
        share_mcpu=config.short_share_mcpu,
        queue_max=config.queue_max,
        idle_timeout=config.short_idle_timeout,
    )
    coord.register_pool(
        "batch", config.long_pool_id,
        phase="long_steady",
        kind="drain_only",
        min_workers=config.long_min_workers,
        max_workers=config.long_max_workers,
        share_mcpu=config.long_share_mcpu,
        queue_max=config.queue_max,
        idle_timeout=config.long_idle_timeout,
    )
    # Initial plan for snapshot display (no enforcement until a change).
    coord.targets = coord.plan_targets(config.cap_initial_mcpu, now)
    return coord


def pool_ids(config: SimConfig) -> dict[str, str]:
    return {"short": config.short_pool_id, "long": config.long_pool_id}


def container_for_traffic(config: SimConfig, traffic: str) -> tuple[str, str]:
    if traffic == config.short_traffic:
        return "api", config.short_pool_id
    return "batch", config.long_pool_id


# ---------------------------------------------------------------------------
# Result + metrics
# ---------------------------------------------------------------------------

@dataclass
class SimulationResult:
    label: str
    policy: ReactionPolicy
    config: SimConfig
    trace: list[TaskSpec]
    records: list[TaskRecord]
    series: list[dict] = field(default_factory=list)
    cut_decision: Optional[object] = None
    end_tick: int = 0
    drained: bool = True
    coord: Optional[PodCoordinator] = None

    def records_for(self, traffic: str) -> list[TaskRecord]:
        return [r for r in self.records if r.spec.traffic == traffic]

    def to_summary(self) -> dict:
        return {
            "label": self.label,
            "policy": self.policy.value,
            "end_tick": self.end_tick,
            "drained": self.drained,
            "class_metrics": {
                cls: class_metrics(self, cls) for cls in ("short", "long")
            },
            "accounting": accounting_metrics(self),
            "cut_decision": self.cut_decision.to_dict() if self.cut_decision else None,
            "final_snapshot": self.coord.snapshot(self.end_tick).to_dict() if self.coord else None,
        }


def _percentile(sorted_values: list[int], q: float) -> Optional[float]:
    if not sorted_values:
        return None
    if len(sorted_values) == 1:
        return float(sorted_values[0])
    pos = (len(sorted_values) - 1) * q
    lo = math.floor(pos)
    hi = math.ceil(pos)
    if lo == hi:
        return float(sorted_values[lo])
    return sorted_values[lo] + (sorted_values[hi] - sorted_values[lo]) * (pos - lo)


def _stats(values: list[int]) -> dict:
    if not values:
        return {"count": 0, "mean": None, "p50": None, "p95": None,
                "p99": None, "max": None}
    sv = sorted(values)
    return {
        "count": len(sv),
        "mean": round(sum(sv) / len(sv), 2),
        "p50": _percentile(sv, 0.50),
        "p95": _percentile(sv, 0.95),
        "p99": _percentile(sv, 0.99),
        "max": sv[-1],
    }


def class_metrics(result: SimulationResult, traffic: str) -> dict:
    recs = result.records_for(traffic)
    arrivals = len(recs)
    rejected = [r for r in recs if r.status is TaskStatus.REJECTED]
    completed = [r for r in recs if r.status is TaskStatus.COMPLETED]
    unfinished = [r for r in recs if r.status not in (TaskStatus.COMPLETED, TaskStatus.REJECTED)]

    latencies = [r.latency_ticks for r in completed if r.latency_ticks is not None]
    waits = [r.wait_ticks for r in completed if r.wait_ticks is not None]
    services = [r.service_ticks for r in completed if r.service_ticks is not None]

    reject_reasons: dict[str, int] = {}
    for r in rejected:
        code = r.reject.code.value if r.reject else "unknown"
        reject_reasons[code] = reject_reasons.get(code, 0) + 1

    # Fairness-ish: fraction of completed tasks whose wait exceeded 10 ticks.
    slow_wait = sum(1 for w in waits if w > 10)

    return {
        "traffic": traffic,
        "arrivals": arrivals,
        "admitted": arrivals - len(rejected),
        "completed": len(completed),
        "rejected": len(rejected),
        "unfinished": len(unfinished),
        "rejection_rate": round(len(rejected) / arrivals, 4) if arrivals else 0.0,
        "reject_reasons": reject_reasons,
        "latency_ticks": _stats(latencies),
        "queue_wait_ticks": _stats(waits),
        "service_ticks": _stats(services),
        "waited_over_10_ticks": slow_wait,
    }


def accounting_metrics(result: SimulationResult) -> dict:
    cfg = result.config
    cut = cfg.cut_at
    after = [p for p in result.series if p["t"] >= cut]
    during_cut = [p for p in after if p.get("phase") == "observe"]
    window = during_cut or after

    cap_after = cfg.cap_after_mcpu
    demand_excess = [max(0, p["demand_mcpu"] - cap_after) for p in window]
    overcommit_series = [max(0, p["committed_mcpu"] - cap_after) for p in window]

    demand_converge = next((p["t"] for p in after if p["demand_mcpu"] <= cap_after), None)
    accounting_converge = next(
        (p["t"] for p in after
         if p["committed_mcpu"] <= cap_after and p.get("pending_total", 0) == 0),
        None,
    )

    # Persistent blocking-condition counts from the final snapshot.
    snap = result.coord.snapshot(result.end_tick) if result.coord else None
    active_codes = sorted({b.code.value for b in snap.active_blocks}) if snap else []

    return {
        "cap_initial_mcpu": cfg.cap_initial_mcpu,
        "cap_after_mcpu": cap_after,
        "cut_at": cut,
        "end_tick": result.end_tick,
        "demand_peak_mcpu": max((p["demand_mcpu"] for p in result.series), default=0),
        "demand_over_cap_tick_points": sum(1 for e in demand_excess if e > 0),
        "demand_max_excess_mcpu": max(demand_excess, default=0),
        "accounting_overcommit_tick_points": sum(1 for e in overcommit_series if e > 0),
        "accounting_max_overcommit_mcpu": max(overcommit_series, default=0),
        "demand_converge_tick": demand_converge,
        "accounting_converge_tick": accounting_converge,
        "loan_total_at_end_mcpu": snap.loan_total_mcpu if snap else None,
        "committed_at_end_mcpu": snap.committed_mcpu if snap else None,
        "snapshot_converged": snap.converged if snap else None,
        "active_block_codes_at_end": active_codes,
        "coordinator_block_counts": dict(result.coord.block_counts) if result.coord else {},
        "final_pools": [p.to_dict() for p in snap.pools] if snap else [],
    }


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------

def _tick_point(t: int, phase: str, coord: PodCoordinator, rejected_cum: int) -> dict:
    pools = list(coord.pools.values())
    # Look up by phase to stay robust.
    short_pool = next((p for p in pools if p.phase.value == "short_burst"), None)
    long_pool = next((p for p in pools if p.phase.value == "long_steady"), None)
    totals = coord.ledger.totals()
    return {
        "t": t,
        "phase": phase,
        "cap_mcpu": coord.ledger.cap_mcpu,
        "alive_short": short_pool.alive_count if short_pool else 0,
        "running_short": short_pool.running_count if short_pool else 0,
        "queued_short": short_pool.queued_count if short_pool else 0,
        "pending_short": short_pool.pending_exit_count if short_pool else 0,
        "idle_short": short_pool.idle_count if short_pool else 0,
        "alive_long": long_pool.alive_count if long_pool else 0,
        "running_long": long_pool.running_count if long_pool else 0,
        "queued_long": long_pool.queued_count if long_pool else 0,
        "pending_long": long_pool.pending_exit_count if long_pool else 0,
        "idle_long": long_pool.idle_count if long_pool else 0,
        "loan_total_mcpu": totals["loan_total_mcpu"],
        "committed_mcpu": totals["committed_mcpu"],
        "ledger_free_mcpu": totals["ledger_free_mcpu"],
        "pending_total": sum(p.pending_exit_count for p in pools),
        "demand_mcpu": sum(p.running_count * p.share_mcpu for p in pools),
        "rejected_cum": rejected_cum,
    }


def run_simulation(
    trace: list[TaskSpec],
    config: Optional[SimConfig] = None,
    policy: ReactionPolicy | str = ReactionPolicy.SHRINK_THREADS,
    label: Optional[str] = None,
) -> SimulationResult:
    """Replay ``trace`` under one reaction policy."""
    cfg = config or SimConfig()
    if isinstance(policy, str):
        policy = ReactionPolicy(policy)
    label = label or policy.value

    coord = build_coordinator(cfg, policy)
    records = [
        TaskRecord(spec, *container_for_traffic(cfg, spec.traffic))
        for spec in trace
    ]
    by_id = {r.spec.task_id: r for r in records}

    result = SimulationResult(
        label=label, policy=policy, config=cfg, trace=list(trace),
        records=records, coord=coord,
    )

    trace_idx = 0
    cut_decision = None
    rejected_cum = 0

    def all_terminal() -> bool:
        return all(r.status in (TaskStatus.COMPLETED, TaskStatus.REJECTED) for r in records)

    # ---- observation horizon -------------------------------------------
    for t in range(cfg.horizon + 1):
        coord.now = t
        if t == cfg.cut_at:
            cut_cap = cfg.cap_after_mcpu if policy is not ReactionPolicy.NONE else cfg.cap_initial_mcpu
            cut_decision = coord.apply_quota_change(cut_cap, t, policy=policy)
            result.cut_decision = cut_decision

        coord.advance(t)
        coord.reconcile(t)

        while trace_idx < len(trace) and trace[trace_idx].arrival <= t:
            spec = trace[trace_idx]
            trace_idx += 1
            rec = by_id[spec.task_id]
            outcome = coord.admit(rec, t)
            if outcome.status is TaskStatus.REJECTED:
                rejected_cum += 1

        coord.dispatch_queued(t)
        result.series.append(_tick_point(t, "observe", coord, rejected_cum))

    # ---- drain phase: let admitted work finish and queues empty ---------
    t = cfg.horizon + 1
    max_t = cfg.horizon + cfg.drain_max_ticks
    while t <= max_t and not all_terminal():
        coord.now = t
        coord.advance(t)
        coord.reconcile(t)
        coord.dispatch_queued(t)
        result.series.append(_tick_point(t, "drain", coord, rejected_cum))
        t += 1

    result.end_tick = t - 1
    result.drained = all_terminal()
    return result


# ---------------------------------------------------------------------------
# Comparison
# ---------------------------------------------------------------------------

def compare_policies(
    config: Optional[SimConfig] = None,
    trace: Optional[list[TaskSpec]] = None,
) -> dict[str, SimulationResult]:
    """Run the shared trace under baseline / shrink / reject."""
    cfg = config or SimConfig()
    tr = trace if trace is not None else generate_trace(cfg)

    baseline_cfg = cfg
    if cfg.cap_after_mcpu != cfg.cap_initial_mcpu:
        import dataclasses
        baseline_cfg = dataclasses.replace(cfg, cap_after_mcpu=cfg.cap_initial_mcpu)

    results = {
        "baseline": run_simulation(tr, baseline_cfg, ReactionPolicy.NONE, "baseline_no_cut"),
        "shrink": run_simulation(tr, cfg, ReactionPolicy.SHRINK_THREADS, "shrink_threads"),
        "reject": run_simulation(tr, cfg, ReactionPolicy.REJECT_NEW, "reject_new"),
    }
    return results
