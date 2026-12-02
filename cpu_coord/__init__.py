"""Pod CPU coordinator.

A Pod shares one CPU upper bound (the cgroup quota / ``cap_mcpu``) across its
containers, while every container keeps a guaranteed floor (``floor_mcpu``).
The coordinator resizes per-phase thread pools against that ledger and
implements the lifecycle rule that borrowed quota stays encumbered until the
borrowing *thread* exits.

All CPU amounts are integer millicores (``1000 mCPU == 1 core``) so the
accounting is exact and reproducible.
"""

from .model import (
    Block,
    BlockCode,
    GrantOutcome,
    Loan,
    LoanState,
    Phase,
    PoolKind,
    PoolView,
    ContainerView,
    PodSnapshot,
    QuotaDecision,
    ResizeAction,
    TaskRecord,
    TaskSpec,
    Worker,
    WorkerState,
    ReactionPolicy,
    TaskStatus,
)
from .ledger import QuotaLedger
from .pools import SimPool
from .coordinator import PodCoordinator
from .trace import generate_trace, SimConfig
from .simulate import run_simulation, compare_policies, SimulationResult
from .real_pool import BorrowedThread

__all__ = [
    "Block",
    "BlockCode",
    "GrantOutcome",
    "Loan",
    "LoanState",
    "Phase",
    "PoolKind",
    "PoolView",
    "ContainerView",
    "PodSnapshot",
    "QuotaDecision",
    "ResizeAction",
    "TaskRecord",
    "TaskSpec",
    "Worker",
    "WorkerState",
    "ReactionPolicy",
    "TaskStatus",
    "QuotaLedger",
    "SimPool",
    "PodCoordinator",
    "generate_trace",
    "SimConfig",
    "run_simulation",
    "compare_policies",
    "SimulationResult",
    "BorrowedThread",
]

__version__ = "1.0.0"
