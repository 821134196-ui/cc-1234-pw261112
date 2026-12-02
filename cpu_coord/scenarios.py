"""Deterministic canonical scenarios for the two core invariants.

The seeded simulation compares policies at scale; these hand-built scenarios
make the lifecycle and classification rules explicit with exact numbers:

* :func:`rule_two_loan_pinning` — a short task finishes but its borrowing
  thread stays alive; the pinned quota cannot be booked as another
  container's floor until the thread exits.
* :func:`cut_classification` — a Pod quota decrease hits an elastic short
  pool with idle borrowed threads (immediate compression) and a drain-only
  long pool whose workers are all busy (mark-and-wait), then converges when
  the long tasks finish and the marked threads exit.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .coordinator import PodCoordinator
from .model import (
    BlockCode,
    Phase,
    PoolKind,
    ReactionPolicy,
    TaskRecord,
    TaskSpec,
    TaskStatus,
)


def _task(tid: str, traffic: str, arrival: int, duration: int,
          container: str, pool_id: str) -> TaskRecord:
    return TaskRecord(TaskSpec(tid, traffic, arrival, duration), container, pool_id)


@dataclass
class Walkthrough:
    title: str
    steps: list[dict[str, Any]] = field(default_factory=list)
    checks: list[dict[str, Any]] = field(default_factory=list)

    def add_step(self, title: str, **payload: Any) -> None:
        self.steps.append({"title": title, **payload})

    def check(self, name: str, passed: bool, detail: str = "") -> None:
        self.checks.append({"name": name, "passed": bool(passed), "detail": detail})

    def all_passed(self) -> bool:
        return all(c["passed"] for c in self.checks)


# ---------------------------------------------------------------------------
# Scenario R: loan pinning vs another container's floor
# ---------------------------------------------------------------------------

def rule_two_loan_pinning() -> Walkthrough:
    w = Walkthrough("规则二：借用额度绑定线程生命周期，线程退出前不得算作他人保底")
    coord = PodCoordinator(cap_mcpu=8000, policy=ReactionPolicy.SHRINK_THREADS, now=0)
    coord.register_container("web", floor_mcpu=2000)
    coord.register_container("etl", floor_mcpu=2000)
    web = coord.register_pool(
        "web", "web.short", Phase.SHORT_BURST, PoolKind.ELASTIC_IMMEDIATE,
        min_workers=2, max_workers=10, share_mcpu=1000, idle_timeout=10**9,
    )

    # Two floor baseline threads seeded; three borrowed threads added for a
    # short-task burst (3 * 1000 mCPU from the 4000 mCPU unreserved slack).
    loan_workers = []
    for i in range(3):
        worker, block = coord.spawn_worker(web, now=1)
        assert worker is not None, block
        loan_workers.append(worker)
    w.add_step(
        "初始：Pod 上限 8000m；web/etl 保底各 2000m（合计 4000）",
        cap_mcpu=coord.ledger.cap_mcpu,
        floors=coord.ledger.floors,
        loan_total_mcpu=coord.ledger.loan_total,
        ledger_free_mcpu=coord.ledger.totals()["ledger_free_mcpu"],
        loan_thread_ids=[w.thread_id for w in loan_workers],
    )

    # One borrowed thread runs a 1-tick short task and finishes it.
    rec = _task("W-1", "short", 1, 1, "web", "web.short")
    web.start_record(loan_workers[0], rec, now=1)
    web.advance(now=2)
    assert rec.status is TaskStatus.COMPLETED
    assert loan_workers[0].state.value == "idle"  # thread stays in the pool

    snap = coord.snapshot(now=2)
    web_view = next(c for c in snap.containers if c.container == "web")
    w.add_step(
        "短任务已完成，但借额度线程仍然存活（IDLE 待在池中）",
        task_status=rec.status.value,
        borrower_thread_id=loan_workers[0].thread_id,
        worker_state=loan_workers[0].state.value,
        web_effective_quota_mcpu=web_view.effective_quota_mcpu,
        web_loan_held_mcpu=web_view.loan_held_mcpu,
        loan_state="active",
    )
    w.check("任务结束但贷款未释放（线程仍存活）",
            coord.ledger.loan_total == 3000,
            f"loan_total={coord.ledger.loan_total} mCPU")

    # The coordinator (or a reconfiguration) tries to book 3000 mCPU as
    # etl's guaranteed floor.  Without the pinned loans there are 4000 mCPU
    # of headroom; with them only 1000 mCPU is free.
    outcome = coord.request_floor_increase("etl", 3000, now=3)
    w.add_step(
        "尝试把 3000m 记作 etl 的保底 → 必须被阻塞",
        requested_delta_mcpu=3000,
        accepted=outcome.ok,
        block_code=outcome.block.code.value if outcome.block else None,
        block_message=outcome.block.message if outcome.block else None,
        encumbering_threads=[
            l["thread_id"] for l in (outcome.block.details.get("encumbering_loans", [])
                                      if outcome.block else [])
        ],
    )
    w.check("保底增配被 LOAN_ENCUMBERED 拒绝",
            (not outcome.ok) and outcome.block.code is BlockCode.LOAN_ENCUMBERED,
            outcome.block.message if outcome.block else "accepted unexpectedly")
    w.check("阻塞原因明细携带持有额度的存活线程",
            outcome.block is not None
            and {l["thread_id"] for l in outcome.block.details["encumbering_loans"]}
            == {w.thread_id for w in loan_workers},
            str(outcome.block.details if outcome.block else None))

    # The elastic pool compresses: its idle borrowed threads exit now.
    action = web.resize_to(target=2, now=4, reason="phase_idle_reclaim")
    released = [l.thread_id for l in coord.ledger.active_loans]
    w.add_step(
        "短任务池立即压缩：3 个空闲借额线程退出（保底线程保留）",
        immediate_retired=action.immediate_retired,
        immediate_floor_touched=action.immediate_floor,
        retired_thread_ids=action.immediate_worker_ids,
        loans_still_active_threads=released,
        loan_total_mcpu=coord.ledger.loan_total,
    )
    w.check("立即压缩退出的全部是借额线程，保底线程未受影响",
             action.immediate_retired == 3 and action.immediate_floor == 0
             and coord.ledger.loan_total == 0,
             f"action={action.to_dict()}")

    # Only now can the quota be counted as etl's floor.
    outcome2 = coord.request_floor_increase("etl", 3000, now=5)
    w.add_step(
        "借额线程退出后，再次申请 etl +3000m 保底 → 生效",
        accepted=outcome2.ok,
        etl_floor_mcpu=coord.ledger.floor("etl"),
        floor_total_mcpu=coord.ledger.floor_total,
        cap_mcpu=coord.ledger.cap_mcpu,
    )
    w.check("线程退出后保底增配成功且不超过 Pod 上限",
            outcome2.ok and coord.ledger.floor_total == 7000 <= coord.ledger.cap_mcpu,
            f"floors={coord.ledger.floors}")
    return w


# ---------------------------------------------------------------------------
# Scenario C: quota decrease classification
# ---------------------------------------------------------------------------

def cut_classification() -> Walkthrough:
    w = Walkthrough("规则三：配额调小——立即压缩的短任务池 vs 只能排空的长任务池")
    coord = PodCoordinator(cap_mcpu=8000, policy=ReactionPolicy.SHRINK_THREADS, now=0)
    coord.register_container("web", floor_mcpu=2000)
    coord.register_container("etl", floor_mcpu=2000)
    web = coord.register_pool(
        "web", "web.short", Phase.SHORT_BURST, PoolKind.ELASTIC_IMMEDIATE,
        min_workers=2, max_workers=10, share_mcpu=1000, idle_timeout=10**9,
    )
    etl = coord.register_pool(
        "etl", "etl.long", Phase.LONG_STEADY, PoolKind.DRAIN_ONLY,
        min_workers=2, max_workers=6, share_mcpu=1000, idle_timeout=None,
    )

    # web: 2 floor + 2 borrowed threads; short burst tasks finish and all four
    # workers are IDLE at cut time (immediately compressible).
    web_loans = []
    for _ in range(2):
        worker, block = coord.spawn_worker(web, now=1)
        assert worker is not None, block
        web_loans.append(worker)
    for i in range(4):
        rec = _task(f"WS-{i}", "short", 1, 1, "web", "web.short")
        # assign to the four alive workers directly via admission
        outcome = coord.admit(rec, now=1)
        assert outcome.accepted, outcome.block
    coord.advance(now=2)  # all four 1-tick tasks complete -> all IDLE

    # etl: 2 floor + 2 borrowed threads all busy with 40-tick long tasks.
    etl_loans = []
    for _ in range(2):
        worker, block = coord.spawn_worker(etl, now=1)
        assert worker is not None, block
        etl_loans.append(worker)
    for i in range(4):
        rec = _task(f"EL-{i}", "long", 1, 40, "etl", "etl.long")
        outcome = coord.admit(rec, now=1)
        assert outcome.accepted, outcome.block
    for t in range(2, 10):  # 8 ticks of work -> ~32 ticks remaining
        coord.advance(now=t)

    pre = coord.snapshot(now=9)
    w.add_step(
        "调额前状态：web 4 线程全空闲；etl 4 线程全忙（长任务剩余约 32 ticks）",
        web={"alive": pre.pools[0].alive, "idle": pre.pools[0].idle,
             "running": pre.pools[0].running},
        etl={"alive": pre.pools[1].alive, "idle": pre.pools[1].idle,
             "running": pre.pools[1].running,
             "max_remaining": max(x.remaining for x in etl.running_workers)},
        loan_total_mcpu=pre.loan_total_mcpu,
        cap_mcpu=pre.cap_mcpu,
    )

    # Quota cut 8000 -> 4000 (exactly the sum of floors; all elastic gone).
    decision = coord.apply_quota_change(4000, now=10, policy=ReactionPolicy.SHRINK_THREADS)
    web_action = next(a for a in decision.actions if a.pool_id == "web.short")
    etl_action = next(a for a in decision.actions if a.pool_id == "etl.long")
    snap_cut = coord.snapshot(now=10)
    w.add_step(
        "配额 8000m → 4000m，协调器给出分级动作与阻塞原因",
        targets=decision.targets,
        web_action=web_action.to_dict(),
        etl_action=etl_action.to_dict(),
        decision_blocks=[b.to_dict() for b in decision.blocks],
        snapshot={"cap": snap_cut.cap_mcpu,
                  "committed": snap_cut.committed_mcpu,
                  "overcommit": snap_cut.overcommit_mcpu,
                  "converged": snap_cut.converged,
                  "active_codes": [b.code.value for b in snap_cut.active_blocks]},
    )
    w.check("短任务池被立即压缩：2 个空闲借额线程当场退出",
            web_action.immediate_retired == 2 and web_action.deferred == 0
            and web_action.immediate_floor == 0,
            str(web_action.to_dict()))
    w.check("长任务池只能排空：2 个忙借额线程被标记，阻塞原因为 DRAIN_PENDING",
            etl_action.immediate_retired == 0 and etl_action.deferred == 2
            and etl_action.deferred_floor == 0
            and any(b.code is BlockCode.SHRINK_DRAIN_PENDING for b in etl_action.blocks),
            str(etl_action.to_dict()))
    w.check("调额后存在瞬时超承诺并给出 CAP_TRANSIENT_OVERCOMMIT 原因",
            snap_cut.overcommit_mcpu == 2000
            and any(b.code is BlockCode.CAP_TRANSIENT_OVERCOMMIT
                    for b in snap_cut.active_blocks),
            f"overcommit={snap_cut.overcommit_mcpu}, codes="
            f"{[b.code.value for b in snap_cut.active_blocks]}")
    w.check("保底线程在两个池中都未被压缩",
            all(p.alive >= p.min_workers for p in snap_cut.pools)
            and web_action.immediate_floor == 0 and etl_action.deferred_floor == 0,
            f"pools={[p.to_dict() for p in snap_cut.pools]}")

    # Advance the long tasks to completion; marked borrowed threads exit and
    # their loans release.
    for t in range(11, 43):
        coord.advance(now=t)
        coord.reconcile(now=t)
    coord.dispatch_queued(now=43)
    snap_end = coord.snapshot(now=43)
    etl_view = next(p for p in snap_end.pools if p.pool_id == "etl.long")
    w.add_step(
        "长任务结束、被标记线程退出后：贷款释放，配额收敛到新上限",
        etl_alive=etl_view.alive,
        etl_pending_exit=etl_view.pending_exit,
        loan_total_mcpu=snap_end.loan_total_mcpu,
        committed_mcpu=snap_end.committed_mcpu,
        overcommit_mcpu=snap_end.overcommit_mcpu,
        converged=snap_end.converged,
        active_codes=[b.code.value for b in snap_end.active_blocks],
    )
    w.check("排空完成后账本收敛（committed <= cap，无待退出线程）",
            snap_end.converged and snap_end.committed_mcpu <= snap_end.cap_mcpu
            and etl_view.pending_exit == 0,
            f"snapshot={snap_end.to_dict()}")
    return w


def run_walkthroughs() -> list[Walkthrough]:
    return [rule_two_loan_pinning(), cut_classification()]
