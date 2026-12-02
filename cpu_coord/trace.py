"""Deterministic two-class workload trace and experiment configuration."""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import Optional

from .model import TaskSpec


@dataclass(frozen=True)
class SimConfig:
    """Scenario parameters (all time in virtual ticks, CPU in millicores)."""

    seed: int = 20261202
    horizon: int = 620            # arrival/observation horizon
    cut_at: int = 200             # tick at which the Pod cap is reduced
    drain_max_ticks: int = 20_000

    # Pod / containers / pools
    cap_initial_mcpu: int = 8000     # 8 cores shared by the Pod
    cap_after_mcpu: int = 5000       # cut to 5 cores (floors total 3000)
    api_floor_mcpu: int = 1500         # container "api"  (short-burst traffic)
    batch_floor_mcpu: int = 1500       # container "batch" (long-steady traffic)

    short_pool_id: str = "api.short"
    long_pool_id: str = "batch.long"
    short_share_mcpu: int = 500        # one worker thread ~ 0.5 core entitlement
    long_share_mcpu: int = 500
    short_min_workers: int = 3          # == api_floor / short_share
    short_max_workers: int = 14
    long_min_workers: int = 3           # == batch_floor / long_share
    long_max_workers: int = 8
    queue_max: int = 200_000
    short_idle_timeout: Optional[int] = 6   # elastic pool reclaims idle borrows quickly
    long_idle_timeout: Optional[int] = None  # drain pool keeps long-lived threads warm

    # Arrival processes (Poisson via exponential inter-arrivals)
    short_rate_per_tick: float = 2.0
    short_duration: tuple[int, int] = (1, 4)
    long_rate_per_tick: float = 0.16
    long_duration: tuple[int, int] = (20, 60)

    # Labels
    short_traffic: str = "short"
    long_traffic: str = "long"

    def topology(self) -> dict:
        return {
            "containers": [
                {"container": "api", "floor_mcpu": self.api_floor_mcpu,
                "pools": [{
                    "pool_id": self.short_pool_id, "phase": "short_burst",
                    "kind": "elastic_immediate",
                    "min_workers": self.short_min_workers,
                    "max_workers": self.short_max_workers,
                    "share_mcpu": self.short_share_mcpu,
                }]},
                {"container": "batch", "floor_mcpu": self.batch_floor_mcpu,
                "pools": [{
                    "pool_id": self.long_pool_id, "phase": "long_steady",
                    "kind": "drain_only",
                    "min_workers": self.long_min_workers,
                    "max_workers": self.long_max_workers,
                    "share_mcpu": self.long_share_mcpu,
                }]},
            ],
        }


def generate_trace(config: SimConfig | None = None) -> list[TaskSpec]:
    """Generate the shared, seeded task trace replayed by every policy run.

    The trace is generated once and reused for all policies so differences in
    outcomes are caused by the reaction policy, not workload luck.
    """
    cfg = config or SimConfig()
    rng = random.Random(cfg.seed)
    specs: list[TaskSpec] = []

    t = 0.0
    seq = 0
    while t < cfg.horizon:
        t += rng.expovariate(cfg.short_rate_per_tick)
        if t >= cfg.horizon:
            break
        seq += 1
        duration = rng.randint(cfg.short_duration[0], cfg.short_duration[1])
        specs.append(TaskSpec(
            task_id=f"S{seq:05d}",
            traffic=cfg.short_traffic,
            arrival=int(t),
            duration=duration,
        ))

    t = 0.0
    seq = 0
    while t < cfg.horizon:
        t += rng.expovariate(cfg.long_rate_per_tick)
        if t >= cfg.horizon:
            break
        seq += 1
        duration = rng.randint(cfg.long_duration[0], cfg.long_duration[1])
        specs.append(TaskSpec(
            task_id=f"L{seq:05d}",
            traffic=cfg.long_traffic,
            arrival=int(t),
            duration=duration,
        ))

    # Stable order: arrival then id (short ids sort before long ids).
    specs.sort(key=lambda s: (s.arrival, s.task_id))
    return specs
