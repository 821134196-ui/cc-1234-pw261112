"""Deterministic virtual thread pool used by the simulation.

A :class:`SimPool` models worker threads as an explicit state machine
(``IDLE -> RUNNING -> IDLE/DEAD``) driven by a virtual clock.  It is the
transport-agnostic counterpart of a real ``ThreadPoolExecutor``: the same
coordinator decisions (loan grants, resize targets, admission gates) apply,
and every worker death fires the coordinator's thread-exit hook so the
pinned loan is released at the correct lifecycle point.

Shrink classification is computed from *runtime state* plus the pool's
compression profile:

* idle workers are retired immediately (``immediate_retired``);
* workers busy with a task are marked ``retire_after_task`` and counted as
  ``deferred``; they exit when their current task completes.
"""

from __future__ import annotations

from collections import deque
from typing import Callable, Optional

from .model import (
    Block,
    BlockCode,
    Phase,
    PoolKind,
    ResizeAction,
    TaskRecord,
    TaskStatus,
    Worker,
    WorkerState,
)


class PoolError(ValueError):
    pass


class SimPool:
    def __init__(
        self,
        pool_id: str,
        container: str,
        phase: Phase,
        kind: PoolKind,
        min_workers: int,
        max_workers: int,
        share_mcpu: int = 500,
        queue_max: int = 100_000,
        idle_timeout: Optional[int] = 6,
        on_worker_exit: Optional[Callable[[Worker, int], None]] = None,
    ):
        if min_workers < 0 or max_workers < min_workers:
            raise PoolError(f"bad worker bounds for {pool_id}: {min_workers}..{max_workers}")
        if share_mcpu <= 0:
            raise PoolError("share_mcpu must be positive")
        self.pool_id = pool_id
        self.container = container
        self.phase = phase
        self.kind = kind
        self.min_workers = min_workers
        self.max_workers = max_workers
        self.share_mcpu = share_mcpu
        self.queue_max = queue_max
        # Loan-funded idle threads are reclaimed after this many idle ticks;
        # None means threads stay warm for the pool's whole lifetime.
        self.idle_timeout = idle_timeout
        self.on_worker_exit = on_worker_exit

        self.workers: list[Worker] = []
        self.queue: deque[TaskRecord] = deque()
        self.latest_blocks: list[Block] = []
        self._worker_seq = 0

    # ------------------------------------------------------------- counts
    @property
    def alive_workers(self) -> list[Worker]:
        return [w for w in self.workers if w.is_alive]

    @property
    def idle_workers(self) -> list[Worker]:
        return [w for w in self.alive_workers if w.state is WorkerState.IDLE]

    @property
    def running_workers(self) -> list[Worker]:
        return [w for w in self.alive_workers if w.state is WorkerState.RUNNING]

    @property
    def pending_exit_workers(self) -> list[Worker]:
        return [w for w in self.alive_workers if w.retire_after_task]

    @property
    def alive_count(self) -> int:
        return len(self.alive_workers)

    @property
    def idle_count(self) -> int:
        return len(self.idle_workers)

    @property
    def running_count(self) -> int:
        return len(self.running_workers)

    @property
    def pending_exit_count(self) -> int:
        return len(self.pending_exit_workers)

    @property
    def queued_count(self) -> int:
        return len(self.queue)

    @property
    def loan_workers(self) -> list[Worker]:
        return [w for w in self.alive_workers if w.loan_id is not None]

    def drain_eta_ticks(self) -> Optional[int]:
        """Worst-case wait (ticks) for marked busy workers to finish."""
        marked = [w for w in self.pending_exit_workers if w.state is WorkerState.RUNNING]
        if not marked:
            return 0 if self.pending_exit_count else None
        return max(w.remaining for w in marked)

    # ---------------------------------------------------------- lifecycle
    def add_worker(
        self,
        thread_id: int,
        funded_by: str,
        loan_id: Optional[str],
        now: int,
    ) -> Worker:
        self._worker_seq += 1
        worker = Worker(
            worker_id=self._worker_seq,
            pool_id=self.pool_id,
            thread_id=thread_id,
            funded_by=funded_by,
            loan_id=loan_id,
            state=WorkerState.IDLE,
            born_at=now,
        )
        self.workers.append(worker)
        return worker

    def _kill(self, worker: Worker, now: int) -> None:
        worker.state = WorkerState.DEAD
        worker.exited_at = now
        if worker.record is not None and worker.record.status is TaskStatus.RUNNING:
            # A worker is only killed from IDLE or after its task completed;
            # this guard keeps bookkeeping honest if a caller misuses it.
            worker.record = None
        if self.on_worker_exit is not None:
            self.on_worker_exit(worker, now)

    def start_record(self, worker: Worker, record: TaskRecord, now: int) -> None:
        worker.state = WorkerState.RUNNING
        worker.record = record
        worker.remaining = record.spec.duration
        worker.idle_ticks = 0
        record.worker_id = worker.worker_id
        if record.admitted_at is None:
            record.admitted_at = now
        record.started_at = now
        record.status = TaskStatus.RUNNING

    def age_idle(self, now: int) -> None:
        """Accumulate idle time for parked workers (drives idle timeout)."""
        for worker in self.idle_workers:
            worker.idle_ticks += 1

    def take_idle_worker(self, record: TaskRecord, now: int) -> Optional[Worker]:
        """Assign ``record`` to an idle worker that is not pending exit."""
        for worker in self.idle_workers:
            if not worker.retire_after_task:
                self.start_record(worker, record, now)
                return worker
        return None

    def enqueue(self, record: TaskRecord, now: int) -> Block:
        if len(self.queue) >= self.queue_max:
            block = Block(
                BlockCode.QUEUE_FULL,
                f"pool {self.pool_id} queue full ({self.queue_max})",
                now,
                {"pool_id": self.pool_id, "queue_max": self.queue_max},
            )
            self.latest_blocks.append(block)
            return block
        record.status = TaskStatus.QUEUED
        if record.admitted_at is None:
            record.admitted_at = now
        self.queue.append(record)
        return Block(BlockCode.QUEUED, f"task {record.spec.task_id} queued", now,
                     {"pool_id": self.pool_id, "queue_len": len(self.queue)})

    def dispatch_queue(self, now: int) -> int:
        """Start as many queued tasks as free, non-retiring workers allow."""
        started = 0
        while self.queue:
            record = self.queue[0]
            worker = self.take_idle_worker(record, now)
            if worker is None:
                break
            self.queue.popleft()
            started += 1
        return started

    # ------------------------------------------------------------- clock
    def advance(self, now: int) -> list[TaskRecord]:
        """Advance all running tasks by one virtual tick.

        Tasks whose duration elapses complete at ``now``; workers marked for
        retirement exit immediately after completing their task, which fires
        the loan-release hook.
        """
        completed: list[TaskRecord] = []
        for worker in self.running_workers:
            worker.remaining -= 1
            if worker.remaining > 0:
                continue
            record = worker.record
            if record is not None:
                record.completed_at = now
                record.status = TaskStatus.COMPLETED
                completed.append(record)
            worker.record = None
            worker.remaining = 0
            if worker.retire_after_task:
                self._kill(worker, now)
            else:
                worker.state = WorkerState.IDLE
        return completed

    # ------------------------------------------------------------ resize
    def _removal_order_idle(self, workers: list[Worker]) -> list[Worker]:
        """Borrowed (loan-funded) idle threads go first; coldest first."""
        return sorted(
            workers,
            key=lambda w: (w.loan_id is None, -w.idle_ticks, w.born_at),
        )

    def _removal_order_busy(self, workers: list[Worker]) -> list[Worker]:
        """Borrowed busy threads first; among them the ones closest to done."""
        return sorted(
            workers,
            key=lambda w: (w.loan_id is None, w.remaining, w.born_at),
        )

    def resize_to(self, target: int, now: int, reason: str = "quota_adjustment") -> ResizeAction:
        """Converge the pool toward ``target`` alive workers.

        Accounting-safe ordering:

        * loan-funded (borrowed) threads are removed before floor-funded
          baseline threads, so the container's guaranteed floor is preserved
          whenever ``target >= min_workers`` (the planner always clamps to
          that);
        * idle excess is retired immediately;
        * running excess is marked ``retire_after_task`` and exits when its
          current task completes (drain).

        Workers already marked are counted as planned exits so repeated calls
        are idempotent.
        """
        target = max(0, int(target))
        before = self.alive_count
        action = ResizeAction(
            pool_id=self.pool_id,
            requested_target=target,
            before_alive=before,
            immediate_retired=0,
            deferred=0,
        )

        planned = self.pending_exit_count  # already scheduled to leave
        converged_alive = before - planned
        excess = converged_alive - target
        if excess <= 0:
            self._record_resize_block(action, now, reason, target, before)
            return action

        # Floor-funded baseline protection: at most
        # max(0, floor_alive - min_workers) floor threads may ever be removed
        # (only relevant when a deep cut forces the floor itself down).
        floor_alive = [w for w in self.alive_workers if w.loan_id is None]
        floor_removal_budget = max(0, len(floor_alive) - self.min_workers)

        # 1) retire idle, non-marked workers right away (loan first)
        idle_candidates = self._removal_order_idle(
            [w for w in self.idle_workers if not w.retire_after_task]
        )
        for worker in idle_candidates:
            if action.immediate_retired >= excess:
                break
            is_floor = worker.loan_id is None
            if is_floor and action.immediate_floor >= floor_removal_budget:
                continue
            self._kill(worker, now)
            action.immediate_retired += 1
            action.immediate_worker_ids.append(worker.worker_id)
            if is_floor:
                action.immediate_floor += 1

        # 2) mark busy workers to drain after their current task
        still_needed = excess - action.immediate_retired
        if still_needed > 0:
            busy_candidates = self._removal_order_busy(
                [w for w in self.running_workers if not w.retire_after_task]
            )
            for worker in busy_candidates:
                if action.deferred >= still_needed:
                    break
                is_floor = worker.loan_id is None
                if is_floor and action.deferred_floor >= floor_removal_budget:
                    continue
                worker.retire_after_task = True
                action.deferred += 1
                action.deferred_worker_ids.append(worker.worker_id)
                if is_floor:
                    action.deferred_floor += 1

        # Structured reasons
        if action.immediate_retired:
            action.blocks.append(Block(
                BlockCode.SHRINK_IMMEDIATE,
                f"pool {self.pool_id}: retired {action.immediate_retired} idle "
                f"worker(s) immediately towards target {target} "
                f"(floor threads touched: {action.immediate_floor})",
                now,
                {"pool_id": self.pool_id, "retired": action.immediate_retired,
                 "worker_ids": action.immediate_worker_ids,
                 "immediate_floor": action.immediate_floor, "reason": reason},
            ))
        if action.deferred:
            eta = self.drain_eta_ticks()
            action.blocks.append(Block(
                BlockCode.SHRINK_DRAIN_PENDING,
                f"pool {self.pool_id}: {action.deferred} busy worker(s) cannot be "
                f"killed mid-task; shrink completes only after their tasks end "
                f"(worst-case ETA ~{eta} ticks; floor threads marked: "
                f"{action.deferred_floor})",
                now,
                {"pool_id": self.pool_id, "deferred": action.deferred,
                 "worker_ids": action.deferred_worker_ids, "eta_ticks": eta,
                 "deferred_floor": action.deferred_floor,
                 "running": self.running_count, "reason": reason},
            ))
        self.latest_blocks = list(action.blocks)
        return action

    def reclaim_idle_timeout(self, now: int,
                             idle_timeout: Optional[int] = None) -> int:
        """Phase-driven elastic reclamation of long-idle borrowed threads.

        Only loan-funded idle workers past ``idle_timeout`` are retired;
        floor-funded baseline threads and warm stand-by borrowed threads are
        kept.  Returns the number of threads retired.
        """
        timeout = self.idle_timeout if idle_timeout is None else idle_timeout
        if timeout is None:
            return 0
        candidates = [
            w for w in self.idle_workers
            if w.loan_id is not None and not w.retire_after_task
            and w.idle_ticks >= timeout
        ]
        candidates.sort(key=lambda w: w.idle_ticks, reverse=True)
        retired = 0
        for worker in candidates:
            self._kill(worker, now)
            retired += 1
        return retired

    def _record_resize_block(self, action: ResizeAction, now: int, reason: str,
                             target: int, before: int) -> None:
        # No reduction needed; surface nothing unless a drain is already pending.
        if self.pending_exit_count:
            eta = self.drain_eta_ticks()
            action.blocks.append(Block(
                BlockCode.SHRINK_DRAIN_PENDING,
                f"pool {self.pool_id}: {self.pending_exit_count} marked worker(s) "
                f"still draining towards target {target} (ETA ~{eta} ticks)",
                now,
                {"pool_id": self.pool_id, "deferred": self.pending_exit_count,
                 "eta_ticks": eta, "reason": reason},
            ))
        self.latest_blocks = list(action.blocks)

    # ------------------------------------------------------------- view
    def view(self, target_workers: Optional[int], now: int,
             blocks: Optional[list[Block]] = None) -> "PoolView":  # noqa: F821
        from .model import PoolView

        pending = self.pending_exit_count
        if pending and self.running_count:
            compressibility = "drain" if self.kind is PoolKind.DRAIN_ONLY else "mixed"
        elif pending:
            compressibility = "drain"
        elif self.idle_count > 0:
            compressibility = "immediate"
        else:
            compressibility = "stable"
        loan_mcpu = sum(self.share_mcpu for w in self.loan_workers)
        return PoolView(
            pool_id=self.pool_id,
            container=self.container,
            phase=self.phase,
            kind=self.kind,
            min_workers=self.min_workers,
            max_workers=self.max_workers,
            share_mcpu=self.share_mcpu,
            alive=self.alive_count,
            idle=self.idle_count,
            running=self.running_count,
            queued=self.queued_count,
            pending_exit=pending,
            target_workers=target_workers,
            loan_threads=len(self.loan_workers),
            loan_mcpu=loan_mcpu,
            running_demand_mcpu=self.running_count * self.share_mcpu,
            drain_eta_ticks=self.drain_eta_ticks(),
            compressibility=compressibility,
            blocks=list(blocks or self.latest_blocks),
        )
