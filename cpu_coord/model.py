"""Domain types: phases, pool kinds, workers, loans, blocks and snapshots."""

from __future__ import annotations

import enum
from dataclasses import dataclass, field
from typing import Any, Optional


# ---------------------------------------------------------------------------
# Enumerations
# ---------------------------------------------------------------------------

class Phase(str, enum.Enum):
    """Task phase / traffic class a pool serves.

    ``SHORT_BURST`` tasks are short-lived and elastic: they may borrow idle
    quota and their pool can usually be compressed immediately by retiring
    idle threads.

    ``LONG_STEADY`` tasks are long-lived and occupy their worker for many
    ticks: a shrink can only mark excess threads to exit after the current
    task finishes (drain).
    """

    SHORT_BURST = "short_burst"
    LONG_STEADY = "long_steady"

    @property
    def traffic_key(self) -> str:
        return "short" if self is Phase.SHORT_BURST else "long"


class PoolKind(str, enum.Enum):
    """Compressibility profile of a thread pool at quota-decrease time."""

    ELASTIC_IMMEDIATE = "elastic_immediate"
    DRAIN_ONLY = "drain_only"


class WorkerState(str, enum.Enum):
    IDLE = "idle"
    RUNNING = "running"
    DEAD = "dead"


class LoanState(str, enum.Enum):
    ACTIVE = "active"
    RELEASED = "released"


class ReactionPolicy(str, enum.Enum):
    """How the coordinator reacts to a Pod quota decrease."""

    # Resize thread pools to the new effective quota: idle threads exit now,
    # busy excess threads drain after their tasks. New tasks keep queueing.
    SHRINK_THREADS = "shrink_threads"
    # Keep every thread alive; gate new task admission against the new
    # concurrency budget and reject what does not fit.
    REJECT_NEW = "reject_new"
    # No reaction (reference run): quota is updated but pools are untouched.
    NONE = "none"


class TaskStatus(str, enum.Enum):
    PENDING = "pending"          # generated, not yet seen by the coordinator
    QUEUED = "queued"            # admitted into the pool queue
    RUNNING = "running"
    COMPLETED = "completed"
    REJECTED = "rejected"


class BlockCode(str, enum.Enum):
    """Machine-readable reason codes for blocks / rejections / conditions."""

    OK = "ok"

    # Admission path
    QUEUED = "queued"
    QUEUE_FULL = "queue_full"
    NO_FREE_QUOTA = "no_free_quota"
    QUOTA_BUDGET_EXHAUSTED = "quota_budget_exhausted"
    ADMISSION_REJECTED = "admission_rejected"
    REJECT_POLICY_ARMED = "reject_policy_armed"

    # Floor / guarantee accounting
    FLOOR_HEADROOM_INSUFFICIENT = "floor_headroom_insufficient"
    LOAN_ENCUMBERED = "loan_encumbered"
    FLOOR_OVERSUBSCRIBED = "floor_oversubscribed"

    # Quota decrease / resize path
    SHRINK_IMMEDIATE = "shrink_immediate"
    SHRINK_DRAIN_PENDING = "shrink_drain_pending"
    CAP_TRANSIENT_OVERCOMMIT = "cap_transient_overcommit"

    # Configuration
    INVALID_QUOTA = "invalid_quota"
    UNKNOWN_CONTAINER = "unknown_container"
    UNKNOWN_POOL = "unknown_pool"


# ---------------------------------------------------------------------------
# Reason blocks
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Block:
    """A structured blocking reason.

    ``code`` is stable for metrics/assertions; ``message`` is human readable;
    ``details`` carries the numbers a caller needs to act on it.
    """

    code: BlockCode
    message: str
    now: int = 0
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code.value,
            "message": self.message,
            "now": self.now,
            "details": _jsonable(self.details),
        }


def _jsonable(value: Any) -> Any:
    if isinstance(value, enum.Enum):
        return value.value
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    return value


# ---------------------------------------------------------------------------
# Quota ledger entities
# ---------------------------------------------------------------------------

@dataclass
class Loan:
    """A quota borrow pinned to one borrowing thread.

    The loan is opened when a borrowed worker thread is created and released
    exactly when that thread exits (``release_at_thread_exit``).  While
    active its ``amount_mcpu`` is encumbered: it must not be counted as
    headroom for another container's floor guarantee.
    """

    loan_id: str
    container: str
    pool_id: str
    thread_id: int
    amount_mcpu: int
    created_at: int
    state: LoanState = LoanState.ACTIVE
    released_at: Optional[int] = None
    release_reason: str = "thread_exited"

    def to_dict(self) -> dict[str, Any]:
        return {
            "loan_id": self.loan_id,
            "container": self.container,
            "pool_id": self.pool_id,
            "thread_id": self.thread_id,
            "amount_mcpu": self.amount_mcpu,
            "created_at": self.created_at,
            "state": self.state.value,
            "released_at": self.released_at,
            "release_reason": self.release_reason,
        }


@dataclass
class GrantOutcome:
    ok: bool
    loan: Optional[Loan] = None
    block: Optional[Block] = None


# ---------------------------------------------------------------------------
# Workload / workers
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class TaskSpec:
    """One task in the deterministic workload trace."""

    task_id: str
    traffic: str          # "short" (Phase.SHORT_BURST) or "long"
    arrival: int          # virtual tick
    duration: int         # ticks of CPU-bound work once started

    @property
    def phase(self) -> Phase:
        return Phase.SHORT_BURST if self.traffic == "short" else Phase.LONG_STEADY


@dataclass
class TaskRecord:
    """Lifecycle record of one task through the simulation."""

    spec: TaskSpec
    container: str
    pool_id: str
    status: TaskStatus = TaskStatus.PENDING
    admitted_at: Optional[int] = None
    started_at: Optional[int] = None
    completed_at: Optional[int] = None
    rejected_at: Optional[int] = None
    reject: Optional[Block] = None
    worker_id: Optional[int] = None

    @property
    def wait_ticks(self) -> Optional[int]:
        if self.started_at is None or self.admitted_at is None:
            return None
        return self.started_at - self.admitted_at

    @property
    def latency_ticks(self) -> Optional[int]:
        if self.completed_at is None:
            return None
        return self.completed_at - self.spec.arrival

    @property
    def service_ticks(self) -> Optional[int]:
        if self.started_at is None or self.completed_at is None:
            return None
        return self.completed_at - self.started_at

    def to_dict(self) -> dict[str, Any]:
        return {
            "task_id": self.spec.task_id,
            "traffic": self.spec.traffic,
            "arrival": self.spec.arrival,
            "duration": self.spec.duration,
            "container": self.container,
            "pool_id": self.pool_id,
            "status": self.status.value,
            "admitted_at": self.admitted_at,
            "started_at": self.started_at,
            "completed_at": self.completed_at,
            "rejected_at": self.rejected_at,
            "wait_ticks": self.wait_ticks,
            "latency_ticks": self.latency_ticks,
            "reject_code": self.reject.code.value if self.reject else None,
        }


@dataclass
class Worker:
    """A simulated (or ledger-tracked) thread-pool worker."""

    worker_id: int
    pool_id: str
    thread_id: int
    funded_by: str                 # "floor" or f"loan:{loan_id}"
    loan_id: Optional[str]
    state: WorkerState = WorkerState.IDLE
    record: Optional[TaskRecord] = None
    remaining: int = 0
    retire_after_task: bool = False
    born_at: int = 0
    exited_at: Optional[int] = None
    idle_ticks: int = 0

    @property
    def is_alive(self) -> bool:
        return self.state is not WorkerState.DEAD

    def to_dict(self) -> dict[str, Any]:
        return {
            "worker_id": self.worker_id,
            "thread_id": self.thread_id,
            "pool_id": self.pool_id,
            "funded_by": self.funded_by,
            "loan_id": self.loan_id,
            "state": self.state.value,
            "remaining": self.remaining,
            "retire_after_task": self.retire_after_task,
            "born_at": self.born_at,
            "exited_at": self.exited_at,
        }


# ---------------------------------------------------------------------------
# Resize / quota decision / snapshots
# ---------------------------------------------------------------------------

@dataclass
class ResizeAction:
    """Result of asking one pool to converge to ``target`` workers."""

    pool_id: str
    requested_target: int
    before_alive: int
    immediate_retired: int          # idle threads terminated right away
    deferred: int                   # busy threads marked to exit after task
    deferred_worker_ids: list[int] = field(default_factory=list)
    immediate_worker_ids: list[int] = field(default_factory=list)
    immediate_floor: int = 0         # of immediate retries, floor-funded (should be 0)
    deferred_floor: int = 0         # of deferred marks, floor-funded (should be 0)
    blocks: list[Block] = field(default_factory=list)

    @property
    def fully_immediate(self) -> bool:
        return self.deferred == 0 and self.immediate_retired > 0

    @property
    def drain_required(self) -> bool:
        return self.deferred > 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "pool_id": self.pool_id,
            "requested_target": self.requested_target,
            "before_alive": self.before_alive,
            "immediate_retired": self.immediate_retired,
            "deferred": self.deferred,
            "deferred_worker_ids": self.deferred_worker_ids,
            "immediate_worker_ids": self.immediate_worker_ids,
            "immediate_floor": self.immediate_floor,
            "deferred_floor": self.deferred_floor,
            "blocks": [b.to_dict() for b in self.blocks],
        }


@dataclass
class QuotaDecision:
    """What the coordinator did (and why) for one quota update."""

    now: int
    old_cap_mcpu: int
    cap_mcpu: int
    policy: ReactionPolicy
    effective_floors_mcpu: dict[str, int]
    targets: dict[str, int]
    actions: list[ResizeAction]
    blocks: list[Block]
    converged_now: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "now": self.now,
            "old_cap_mcpu": self.old_cap_mcpu,
            "cap_mcpu": self.cap_mcpu,
            "policy": self.policy.value,
            "effective_floors_mcpu": self.effective_floors_mcpu,
            "targets": self.targets,
            "actions": [a.to_dict() for a in self.actions],
            "blocks": [b.to_dict() for b in self.blocks],
            "converged_now": self.converged_now,
        }


@dataclass
class PoolView:
    pool_id: str
    container: str
    phase: Phase
    kind: PoolKind
    min_workers: int
    max_workers: int
    share_mcpu: int
    alive: int
    idle: int
    running: int
    queued: int
    pending_exit: int
    target_workers: Optional[int]
    loan_threads: int
    loan_mcpu: int
    running_demand_mcpu: int
    drain_eta_ticks: Optional[int]
    compressibility: str            # "immediate" | "drain" | "mixed" | "stable"
    blocks: list[Block]

    def to_dict(self) -> dict[str, Any]:
        return {
            "pool_id": self.pool_id,
            "container": self.container,
            "phase": self.phase.value,
            "kind": self.kind.value,
            "min_workers": self.min_workers,
            "max_workers": self.max_workers,
            "share_mcpu": self.share_mcpu,
            "alive": self.alive,
            "idle": self.idle,
            "running": self.running,
            "queued": self.queued,
            "pending_exit": self.pending_exit,
            "target_workers": self.target_workers,
            "loan_threads": self.loan_threads,
            "loan_mcpu": self.loan_mcpu,
            "running_demand_mcpu": self.running_demand_mcpu,
            "drain_eta_ticks": self.drain_eta_ticks,
            "compressibility": self.compressibility,
            "blocks": [b.to_dict() for b in self.blocks],
        }


@dataclass
class ContainerView:
    container: str
    floor_requested_mcpu: int
    floor_effective_mcpu: int
    loan_held_mcpu: int
    loan_threads: int
    effective_quota_mcpu: int       # floor_effective + active own loans
    running_demand_mcpu: int
    pools: list[str]

    def to_dict(self) -> dict[str, Any]:
        return {
            "container": self.container,
            "floor_requested_mcpu": self.floor_requested_mcpu,
            "floor_effective_mcpu": self.floor_effective_mcpu,
            "loan_held_mcpu": self.loan_held_mcpu,
            "loan_threads": self.loan_threads,
            "effective_quota_mcpu": self.effective_quota_mcpu,
            "running_demand_mcpu": self.running_demand_mcpu,
            "pools": self.pools,
        }


@dataclass
class PodSnapshot:
    now: int
    cap_mcpu: int
    floor_total_requested_mcpu: int
    floor_total_effective_mcpu: int
    loan_total_mcpu: int
    committed_mcpu: int              # effective floors + active loans (requested floors used?)
    ledger_free_mcpu: int            # cap - floor_total_requested - loan_total
    overcommit_mcpu: int             # max(0, committed - cap)
    converged: bool
    containers: list[ContainerView]
    pools: list[PoolView]
    active_blocks: list[Block]
    block_counts: dict[str, int]

    def to_dict(self) -> dict[str, Any]:
        return {
            "now": self.now,
            "cap_mcpu": self.cap_mcpu,
            "floor_total_requested_mcpu": self.floor_total_requested_mcpu,
            "floor_total_effective_mcpu": self.floor_total_effective_mcpu,
            "loan_total_mcpu": self.loan_total_mcpu,
            "committed_mcpu": self.committed_mcpu,
            "ledger_free_mcpu": self.ledger_free_mcpu,
            "overcommit_mcpu": self.overcommit_mcpu,
            "converged": self.converged,
            "containers": [c.to_dict() for c in self.containers],
            "pools": [p.to_dict() for p in self.pools],
            "active_blocks": [b.to_dict() for b in self.active_blocks],
            "block_counts": dict(self.block_counts),
        }
