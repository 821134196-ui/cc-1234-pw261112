"""The Pod coordinator: quota changes -> per-pool resize plan -> actions.

The coordinator is policy-agnostic mechanics plus two reaction modes:

* :attr:`ReactionPolicy.SHRINK_THREADS` — a quota decrease is enforced by
  resizing pools.  Idle workers exit immediately; busy excess workers are
  marked to drain after their current task.  New tasks keep entering the
  pool queue.
* :attr:`ReactionPolicy.REJECT_NEW` — threads are retained; after the decrease
  the coordinator arms a per-pool concurrency budget derived from the new
  quota and rejects tasks that cannot be served within it (structured
  ``QUOTA_BUDGET_EXHAUSTED`` reasons).

Every externally visible decision carries machine-readable
:class:`~cpu_coord.model.Block` reasons, and :meth:`snapshot` exposes the
quota actually in effect right now (floor + thread-pinned loans) together
with the active blocking conditions.
"""

from __future__ import annotations

from collections import Counter
from typing import Optional

from .ledger import QuotaLedger
from .model import (
    Block,
    BlockCode,
    ContainerView,
    GrantOutcome,
    Phase,
    PodSnapshot,
    PoolKind,
    PoolView,
    QuotaDecision,
    ReactionPolicy,
    ResizeAction,
    TaskRecord,
    TaskStatus,
    Worker,
)
from .pools import SimPool


class AdmissionResult:
    """Outcome of :meth:`PodCoordinator.admit`."""

    def __init__(self, status: TaskStatus, block: Optional[Block] = None,
                 worker_id: Optional[int] = None):
        self.status = status
        self.block = block
        self.worker_id = worker_id

    @property
    def accepted(self) -> bool:
        return self.status in (TaskStatus.RUNNING, TaskStatus.QUEUED)

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        return f"AdmissionResult({self.status.value}, block={self.block.code if self.block else None})"


class ContainerSpec:
    __slots__ = ("container", "floor_mcpu", "priority", "floor_weight")

    def __init__(self, container: str, floor_mcpu: int, priority: int = 1,
                 floor_weight: float = 1.0):
        self.container = container
        self.floor_mcpu = floor_mcpu
        self.priority = priority
        self.floor_weight = floor_weight


class PodCoordinator:
    def __init__(self, cap_mcpu: int,
                 policy: ReactionPolicy = ReactionPolicy.SHRINK_THREADS,
                 now: int = 0):
        if cap_mcpu < 0:
            raise ValueError("cap_mcpu must be >= 0")
        self.ledger = QuotaLedger(cap_mcpu)
        self.policy = policy
        self.now = now

        self.containers: dict[str, ContainerSpec] = {}
        self.pools: dict[str, SimPool] = {}
        self.pool_container: dict[str, str] = {}
        self.pool_floor_weight: dict[str, float] = {}

        self.decisions: list[QuotaDecision] = []
        self.block_counts: Counter[str] = Counter()
        self.block_log: list[Block] = []

        # Plan state
        self.targets: dict[str, int] = {}
        self.ceilings: dict[str, int] = {}     # enforced alive ceiling (shrink mode)
        self.budgets: dict[str, int] = {}      # running-task budget (reject mode)
        self.quota_change_applied = False
        self._thread_seq = 0

    # ---------------------------------------------------------- registration
    def register_container(self, container: str, floor_mcpu: int,
                           priority: int = 1) -> ContainerSpec:
        spec = ContainerSpec(container, floor_mcpu, priority)
        self.containers[container] = spec
        self.ledger.register_floor(container, floor_mcpu)
        return spec

    def register_pool(
        self,
        container: str,
        pool_id: str,
        phase: Phase | str,
        kind: PoolKind | str,
        min_workers: int,
        max_workers: int,
        share_mcpu: int = 500,
        queue_max: int = 100_000,
        floor_weight: float = 1.0,
        idle_timeout: Optional[int] = 6,
        seed_floor_workers: bool = True,
    ) -> SimPool:
        if container not in self.containers:
            raise KeyError(f"unknown container {container!r}; register it first")
        phase = Phase(phase) if isinstance(phase, str) else phase
        kind = PoolKind(kind) if isinstance(kind, str) else kind
        floor_mcpu = self.containers[container].floor_mcpu
        if min_workers * share_mcpu > floor_mcpu:
            raise ValueError(
                f"pool {pool_id}: min_workers {min_workers} * share {share_mcpu} "
                f"= {min_workers * share_mcpu} exceeds container floor {floor_mcpu}"
            )

        pool = SimPool(
            pool_id=pool_id,
            container=container,
            phase=phase,
            kind=kind,
            min_workers=min_workers,
            max_workers=max_workers,
            share_mcpu=share_mcpu,
            queue_max=queue_max,
            idle_timeout=idle_timeout,
            on_worker_exit=self._on_worker_exit,
        )
        self.pools[pool_id] = pool
        self.pool_container[pool_id] = container
        self.pool_floor_weight[pool_id] = floor_weight

        # The guaranteed floor funds the baseline (min) threads up front.
        if seed_floor_workers:
            for _ in range(min_workers):
                self._thread_seq += 1
                pool.add_worker(self._thread_seq, "floor", None, self.now)
        return pool

    # ------------------------------------------------------------- blocks
    def record_block(self, block: Optional[Block]) -> None:
        if block is None:
            return
        self.block_counts[block.code.value] += 1
        if len(self.block_log) < 5000:
            self.block_log.append(block)

    def _reject_record(self, record: TaskRecord, block: Block, now: int) -> AdmissionResult:
        record.status = TaskStatus.REJECTED
        record.reject = block
        record.rejected_at = now
        self.record_block(block)
        return AdmissionResult(TaskStatus.REJECTED, block=block)

    def _on_worker_exit(self, worker: Worker, now: int) -> None:
        """Lifecycle hook: a thread exiting releases its pinned loan."""
        self.ledger.release_thread(worker.thread_id, now, reason="thread_exited")

    def notify_thread_exited(self, thread_id: int, now: Optional[int] = None):
        """Public lifecycle hook for externally managed (real) threads.

        Adapters that run their own ``threading.Thread`` workers call this from
        the thread's exit path; the loan pinned to ``thread_id`` is released
        only here — task completion alone never does.
        """
        return self.ledger.release_thread(
            thread_id, now if now is not None else self.now, reason="thread_exited")

    # ----------------------------------------------------------- planning
    def _effective_floors(self, cap_mcpu: int) -> tuple[dict[str, int], list[Block]]:
        """Return enforceable floors under ``cap_mcpu``.

        When the configured floors sum to more than the cap (a deep decrease),
        scale them proportionally with largest-remainder rounding and report
        ``FLOOR_OVERSUBSCRIBED``.
        """
        requested = self.ledger.floors
        total = sum(requested.values())
        blocks: list[Block] = []
        if total <= cap_mcpu:
            return dict(requested), blocks

        raw = {c: f * cap_mcpu / total for c, f in requested.items()}
        effective = {c: int(v) for c, v in raw.items()}
        remainder = cap_mcpu - sum(effective.values())
        order = sorted(requested, key=lambda c: raw[c] - int(raw[c]), reverse=True)
        i = 0
        while remainder > 0 and order:
            effective[order[i % len(order)]] += 1
            remainder -= 1
            i += 1
        blocks.append(Block(
            BlockCode.FLOOR_OVERSUBSCRIBED,
            f"configured floors sum to {total} mCPU but Pod cap is now "
            f"{cap_mcpu} mCPU; guarantees degraded proportionally to "
            f"{effective}",
            self.now,
            {"requested_floors": requested, "effective_floors": effective,
             "cap_mcpu": cap_mcpu, "floor_total_requested": total},
        ))
        self.record_block(blocks[-1])
        return effective, blocks

    def plan_targets(self, cap_mcpu: int, now: int) -> dict[str, int]:
        """Allocate worker slots per pool from the current cap.

        Floor mCPU is split among a container's pools by ``floor_weight``;
        baseline workers are ``floor_budget // share``.  The remaining quota
        is distributed as borrow slots by current demand weight
        (running + queued + 1), largest remainder.  Targets are clamped to
        each pool's ``max_workers``.
        """
        effective_floors, _ = self._effective_floors(cap_mcpu)

        # Split each container's effective floor across its pools.
        floor_budget: dict[str, int] = {pid: 0 for pid in self.pools}
        for cid, spec in self.containers.items():
            pids = [pid for pid, c in self.pool_container.items() if c == cid]
            if not pids:
                continue
            weights = {pid: max(1e-9, self.pool_floor_weight[pid]) for pid in pids}
            wsum = sum(weights.values())
            raw = {pid: effective_floors.get(cid, 0) * weights[pid] / wsum for pid in pids}
            alloc = {pid: int(v) for pid, v in raw.items()}
            rem = effective_floors.get(cid, 0) - sum(alloc.values())
            order = sorted(pids, key=lambda p: raw[p] - int(raw[p]), reverse=True)
            i = 0
            while rem > 0 and order:
                alloc[order[i % len(order)]] += 1
                rem -= 1
                i += 1
            for pid in pids:
                floor_budget[pid] = alloc[pid]

        base_workers = {
            pid: floor_budget[pid] // pool.share_mcpu
            for pid, pool in self.pools.items()
        }
        base_cost = sum(base_workers[pid] * self.pools[pid].share_mcpu for pid in self.pools)
        borrow_mcpu = max(0, cap_mcpu - base_cost)

        # Elastic (non-floor) quota is shared fairly across pools by their
        # declared floor weight (equal weights for the two traffic classes
        # in the experiment).  Instantaneous demand drives continuous
        # scale-up/queueing through admission, not the cut-time entitlement
        # split, so a momentarily idle pool cannot be starved at a cut.
        weights = {pid: max(1e-9, self.pool_floor_weight[pid]) for pid in self.pools}
        wsum = sum(weights.values()) or 1.0
        raw_borrow = {pid: borrow_mcpu * weights[pid] / wsum for pid in self.pools}
        borrow_budget = {pid: int(v) for pid, v in raw_borrow.items()}
        rem = borrow_mcpu - sum(borrow_budget.values())
        order = sorted(self.pools, key=lambda p: raw_borrow[p] - int(raw_borrow[p]), reverse=True)
        i = 0
        while rem > 0 and order:
            borrow_budget[order[i % len(order)]] += 1
            rem -= 1
            i += 1

        targets: dict[str, int] = {}
        for pid, pool in self.pools.items():
            borrow_slots = borrow_budget[pid] // pool.share_mcpu
            target = base_workers[pid] + borrow_slots
            targets[pid] = max(pool.min_workers, min(pool.max_workers, target))
        return targets

    # ------------------------------------------------------- quota updates
    def apply_quota_change(self, new_cap_mcpu: int, now: int,
                            policy: Optional[ReactionPolicy] = None) -> QuotaDecision:
        """Apply a Pod cap change and execute the configured reaction."""
        old_cap = self.ledger.cap_mcpu
        self.now = now
        if policy is not None:
            self.policy = policy
        if new_cap_mcpu < 0:
            block = Block(BlockCode.INVALID_QUOTA,
                          f"refuse negative cap {new_cap_mcpu}", now)
            self.record_block(block)
            raise ValueError(block.message)

        self.ledger.set_cap(new_cap_mcpu)
        effective_floors, floor_blocks = self._effective_floors(new_cap_mcpu)
        targets = self.plan_targets(new_cap_mcpu, now)
        self.targets = dict(targets)
        self.quota_change_applied = True

        actions: list[ResizeAction] = []
        blocks: list[Block] = list(floor_blocks)

        if self.policy is ReactionPolicy.SHRINK_THREADS:
            self.ceilings = dict(targets)
            self.budgets = {}
            for pid, target in targets.items():
                action = self.pools[pid].resize_to(
                    target, now, reason=f"cap {old_cap} -> {new_cap_mcpu}")
                actions.append(action)
                blocks.extend(action.blocks)
        elif self.policy is ReactionPolicy.REJECT_NEW:
            self.budgets = dict(targets)
            self.ceilings = {}
            for pid, target in targets.items():
                pool = self.pools[pid]
                blocks.append(Block(
                    BlockCode.REJECT_POLICY_ARMED,
                    f"reject-new armed for pool {pid}: keep {pool.alive_count} threads; "
                    f"new tasks admitted only while running < budget {target} workers "
                    f"(new cap {new_cap_mcpu} mCPU)",
                    now,
                    {"pool_id": pid, "budget_workers": target,
                     "alive_workers": pool.alive_count,
                     "running_workers": pool.running_count,
                     "new_cap_mcpu": new_cap_mcpu},
                ))
                self.record_block(blocks[-1])
        else:  # NONE: report plan only, do not touch pools or gates
            self.ceilings = {}
            self.budgets = {}

        # Live global conditions after the action.
        blocks.extend(self._global_condition_blocks(now))
        converged_now = self._is_converged()

        decision = QuotaDecision(
            now=now,
            old_cap_mcpu=old_cap,
            cap_mcpu=new_cap_mcpu,
            policy=self.policy,
            effective_floors_mcpu=effective_floors,
            targets=targets,
            actions=actions,
            blocks=blocks,
            converged_now=converged_now,
        )
        self.decisions.append(decision)
        return decision

    # ------------------------------------------------------------- ticking
    def spawn_worker(self, pool: SimPool, now: int) -> tuple[Optional[Worker], Optional[Block]]:
        """Create a loan-funded worker for ``pool`` if the ledger allows."""
        self._thread_seq += 1
        thread_id = self._thread_seq
        outcome = self.ledger.try_grant_loan(
            pool.container, pool.pool_id, thread_id, pool.share_mcpu, now)
        if not outcome.ok:
            self.record_block(outcome.block)
            return None, outcome.block
        worker = pool.add_worker(
            thread_id, f"loan:{outcome.loan.loan_id}", outcome.loan.loan_id, now)
        return worker, None

    def reconcile(self, now: int) -> None:
        """Phase-driven / quota-driven pool reconciliation, once per tick.

        Pre-cut behaviour is policy-independent so compared runs start from
        identical state: elastic pools reclaim idle borrowed threads.
        After a decrease:

        * ``SHRINK_THREADS`` keeps converging every pool to its target
          (idempotent immediate retire + drain completion);
        * ``REJECT_NEW`` leaves thread sets untouched;
        * ``NONE`` keeps the elastic idle reclamation.
        """
        self.now = now
        for pool in self.pools.values():
            pool.age_idle(now)
            if (self.quota_change_applied
                    and self.policy is ReactionPolicy.SHRINK_THREADS):
                target = self.ceilings.get(pool.pool_id, pool.min_workers)
                pool.resize_to(target, now, reason="convergence")
            elif (not self.quota_change_applied
                  or self.policy is ReactionPolicy.NONE):
                # Phase-driven elastic reclamation of long-idle borrowed threads.
                pool.reclaim_idle_timeout(now)

    def admit(self, record: TaskRecord, now: int) -> AdmissionResult:
        """Admit one task according to the active policy and quota state."""
        self.now = now
        pool = self.pools.get(record.pool_id)
        if pool is None:
            block = Block(BlockCode.UNKNOWN_POOL,
                          f"unknown pool {record.pool_id!r}", now,
                          {"pool_id": record.pool_id})
            return self._reject_record(record, block, now)

        if record.status in (TaskStatus.COMPLETED, TaskStatus.REJECTED):
            return AdmissionResult(record.status)

        # 1) Reject-new reaction: the new concurrency budget is checked BEFORE
        #    handing work to a retained idle thread, so warm excess threads
        #    cannot push concurrent execution past the effective quota.
        if self.quota_change_applied and self.policy is ReactionPolicy.REJECT_NEW:
            budget = self.budgets.get(pool.pool_id, pool.max_workers)
            if pool.running_count >= budget:
                block = Block(
                    BlockCode.QUOTA_BUDGET_EXHAUSTED,
                    f"reject new task {record.spec.task_id}: pool {pool.pool_id} has "
                    f"{pool.running_count} running workers >= effective budget "
                    f"{budget} under cap {self.ledger.cap_mcpu} mCPU",
                    now,
                    {"pool_id": pool.pool_id, "running": pool.running_count,
                     "budget_workers": budget, "alive": pool.alive_count,
                     "cap_mcpu": self.ledger.cap_mcpu,
                     "traffic": record.spec.traffic},
                )
                return self._reject_record(record, block, now)
            worker = pool.take_idle_worker(record, now)
            if worker is not None:
                return AdmissionResult(TaskStatus.RUNNING, worker_id=worker.worker_id)
            block = Block(
                BlockCode.ADMISSION_REJECTED,
                f"reject new task {record.spec.task_id}: budget {budget} has room "
                f"but no idle worker and reject-new policy does not grow the pool "
                f"(running {pool.running_count}, alive {pool.alive_count})",
                now,
                {"pool_id": pool.pool_id, "running": pool.running_count,
                 "budget_workers": budget, "alive": pool.alive_count},
            )
            return self._reject_record(record, block, now)

        # 2) A live idle worker (floor- or loan-funded) can take it at once.
        worker = pool.take_idle_worker(record, now)
        if worker is not None:
            return AdmissionResult(TaskStatus.RUNNING, worker_id=worker.worker_id)

        # 3) Try to grow the pool with a borrowed worker.
        expected_alive = pool.alive_count - pool.pending_exit_count
        ceiling = self.ceilings.get(pool.pool_id) if self.quota_change_applied else None
        can_grow = pool.alive_count < pool.max_workers
        if ceiling is not None:
            can_grow = can_grow and expected_alive < ceiling
        if can_grow:
            worker, _block = self.spawn_worker(pool, now)
            if worker is not None:
                started = pool.take_idle_worker(record, now)
                return AdmissionResult(
                    TaskStatus.RUNNING,
                    worker_id=(started or worker).worker_id)

        # 4) Otherwise queue (shrink / pre-cut / none paths).
        qblock = pool.enqueue(record, now)
        if qblock.code is BlockCode.QUEUE_FULL:
            return self._reject_record(record, qblock, now)
        return AdmissionResult(TaskStatus.QUEUED)

    def dispatch_queued(self, now: int) -> int:
        total = 0
        for pool in self.pools.values():
            total += pool.dispatch_queue(now)
        return total

    def advance(self, now: int) -> list:
        completed = []
        for pool in self.pools.values():
            completed.extend(pool.advance(now))
        return completed

    # ----------------------------------------------------- floor operations
    def request_floor_increase(self, container: str, delta_mcpu: int,
                               now: int) -> GrantOutcome:
        """Public API for the rule: borrowed pinned quota blocks floor grants.

        Returns a :class:`~cpu_coord.model.GrantOutcome`; on failure the
        structured :class:`Block` is also counted in ``block_counts``.
        """
        outcome = self.ledger.try_increase_floor(container, delta_mcpu, now)
        if outcome.ok:
            spec = self.containers.get(container)
            if spec is not None:
                spec.floor_mcpu = self.ledger.floor(container)
        else:
            self.record_block(outcome.block)
        return outcome

    # ------------------------------------------------------------ snapshot
    def _global_condition_blocks(self, now: int) -> list[Block]:
        blocks: list[Block] = []
        totals = self.ledger.totals()
        if totals["overcommit_mcpu"] > 0:
            blocks.append(Block(
                BlockCode.CAP_TRANSIENT_OVERCOMMIT,
                f"committed quota {totals['committed_mcpu']} mCPU exceeds cap "
                f"{totals['cap_mcpu']} mCPU by {totals['overcommit_mcpu']} mCPU "
                f"(in-flight tasks / threads draining)",
                now,
                totals,
            ))
        if self.ledger.floor_total > self.ledger.cap_mcpu:
            blocks.append(Block(
                BlockCode.FLOOR_OVERSUBSCRIBED,
                f"requested floors {self.ledger.floor_total} > cap {self.ledger.cap_mcpu}",
                now,
                {"floor_total_mcpu": self.ledger.floor_total,
                 "cap_mcpu": self.ledger.cap_mcpu},
            ))
        return blocks

    def _is_converged(self) -> bool:
        totals = self.ledger.totals()
        if totals["overcommit_mcpu"] > 0:
            return False
        if any(p.pending_exit_count > 0 for p in self.pools.values()):
            return False
        if self.ledger.floor_total > self.ledger.cap_mcpu:
            return False
        return True

    def snapshot(self, now: Optional[int] = None) -> PodSnapshot:
        now = self.now if now is None else now
        totals = self.ledger.totals()
        eff_floors, _ = self._effective_floors(self.ledger.cap_mcpu)

        container_views: list[ContainerView] = []
        for cid, spec in self.containers.items():
            c_pools = [pid for pid, c in self.pool_container.items() if c == cid]
            loan_mcpu = sum(
                self.pools[pid].share_mcpu
                for pid in c_pools for w in self.pools[pid].loan_workers
            )
            loan_threads = sum(len(self.pools[pid].loan_workers) for pid in c_pools)
            running_demand = sum(self.pools[pid].running_count * self.pools[pid].share_mcpu
                                 for pid in c_pools)
            container_views.append(ContainerView(
                container=cid,
                floor_requested_mcpu=spec.floor_mcpu,
                floor_effective_mcpu=eff_floors.get(cid, spec.floor_mcpu),
                loan_held_mcpu=loan_mcpu,
                loan_threads=loan_threads,
                effective_quota_mcpu=eff_floors.get(cid, spec.floor_mcpu) + loan_mcpu,
                running_demand_mcpu=running_demand,
                pools=c_pools,
            ))

        pool_views: list[PoolView] = []
        active_blocks: list[Block] = self._global_condition_blocks(now)
        for pid, pool in self.pools.items():
            target = self.targets.get(pid)
            view = pool.view(target, now)
            pool_views.append(view)
            active_blocks.extend(view.blocks)

        # De-duplicate identical active blocks (code+message+pool) while keeping order.
        seen: set[tuple] = set()
        deduped: list[Block] = []
        for b in active_blocks:
            key = (b.code.value, b.message)
            if key in seen:
                continue
            seen.add(key)
            deduped.append(b)

        return PodSnapshot(
            now=now,
            cap_mcpu=self.ledger.cap_mcpu,
            floor_total_requested_mcpu=self.ledger.floor_total,
            floor_total_effective_mcpu=sum(eff_floors.values()),
            loan_total_mcpu=totals["loan_total_mcpu"],
            committed_mcpu=totals["committed_mcpu"],
            ledger_free_mcpu=totals["ledger_free_mcpu"],
            overcommit_mcpu=totals["overcommit_mcpu"],
            converged=self._is_converged(),
            containers=container_views,
            pools=pool_views,
            active_blocks=deduped,
            block_counts=dict(self.block_counts),
        )

    # Convenience alias requested by the spec language.
    def effective_quotas(self, now: Optional[int] = None) -> PodSnapshot:
        return self.snapshot(now)
