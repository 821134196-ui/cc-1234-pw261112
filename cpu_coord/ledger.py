"""Pod-level quota ledger.

Accounting model (millicores, integer)
--------------------------------------

* ``cap_mcpu``            — the Pod's shared CPU upper bound (cgroup quota).
* ``floors[c]``           — per-container guaranteed reservation (保底).
  The configured floors are expected to satisfy ``sum(floors) <= cap``; if a
  cap decrease breaks that, the coordinator computes proportional *effective*
  floors and raises ``FLOOR_OVERSUBSCRIBED``.
* ``loans[thread_id]``    — quota borrowed by a live borrowing thread.  A loan
  is opened when a loan-funded worker thread is created and released **only**
  when that thread exits (``release_thread``).  A task finishing early does
  NOT release it: a pooled thread may stay alive and the rule in this task is
  that the pinned share cannot be booked as another container's floor until
  the thread is gone.

Identity at any instant::

    ledger_free = cap - sum(floors) - sum(active loans)

``ledger_free`` is the only capacity that may back a new borrow or a new floor
commitment.  After a cap decrease with in-flight drains it can go negative;
that transient over-commit is exactly the "long pool can only wait" window.
"""

from __future__ import annotations

from collections import defaultdict
from typing import Optional

from .model import Block, BlockCode, GrantOutcome, Loan, LoanState


class LedgerError(ValueError):
    """Invalid ledger operation (bad amounts / unknown entities)."""


class QuotaLedger:
    def __init__(self, cap_mcpu: int):
        if cap_mcpu < 0:
            raise LedgerError("cap_mcpu must be >= 0")
        self.cap_mcpu = int(cap_mcpu)
        self._floors: dict[str, int] = {}
        self._loans: dict[str, Loan] = {}          # loan_id -> Loan
        self._thread_index: dict[int, str] = {}    # thread_id -> loan_id
        self._loan_seq = 0
        self.block_counts: dict[BlockCode, int] = defaultdict(int)

    # ------------------------------------------------------------------ cap
    def set_cap(self, cap_mcpu: int) -> None:
        cap_mcpu = int(cap_mcpu)
        if cap_mcpu < 0:
            raise LedgerError("cap_mcpu must be >= 0")
        self.cap_mcpu = cap_mcpu

    # --------------------------------------------------------------- floors
    def register_floor(self, container: str, floor_mcpu: int) -> None:
        if floor_mcpu < 0:
            raise LedgerError(f"floor for {container!r} must be >= 0")
        self._floors[container] = int(floor_mcpu)

    def floor(self, container: str) -> int:
        return self._floors.get(container, 0)

    @property
    def floors(self) -> dict[str, int]:
        return dict(self._floors)

    @property
    def floor_total(self) -> int:
        return sum(self._floors.values())

    # --------------------------------------------------------------- loans
    @property
    def active_loans(self) -> list[Loan]:
        return [l for l in self._loans.values() if l.state is LoanState.ACTIVE]

    @property
    def loan_total(self) -> int:
        return sum(l.amount_mcpu for l in self.active_loans)

    def loan_for_thread(self, thread_id: int) -> Optional[Loan]:
        loan_id = self._thread_index.get(thread_id)
        return self._loans.get(loan_id) if loan_id else None

    def _count(self, code: BlockCode) -> None:
        self.block_counts[code] += 1

    def try_grant_loan(
        self,
        container: str,
        pool_id: str,
        thread_id: int,
        amount_mcpu: int,
        now: int,
    ) -> GrantOutcome:
        """Grant a borrow of ``amount_mcpu`` pinned to ``thread_id``.

        The grant is rejected with a structured block when the non-floor part
        of the cap cannot cover it.  Existing loans stay encumbered even if
        the cap has since been lowered (the caller must drive thread exits).
        """
        amount_mcpu = int(amount_mcpu)
        if amount_mcpu <= 0:
            return GrantOutcome(
                False,
                block=Block(
                    BlockCode.INVALID_QUOTA,
                    f"loan amount must be positive, got {amount_mcpu}",
                    now,
                    {"amount_mcpu": amount_mcpu},
                ),
            )
        if thread_id in self._thread_index:
            existing = self.loan_for_thread(thread_id)
            return GrantOutcome(
                False,
                block=Block(
                    BlockCode.INVALID_QUOTA,
                    f"thread {thread_id} already holds loan "
                    f"{existing.loan_id if existing else '?'}",
                    now,
                    {"thread_id": thread_id, "loan_id": existing.loan_id if existing else None},
                ),
            )

        free = self.cap_mcpu - self.floor_total - self.loan_total
        if amount_mcpu > free:
            block = Block(
                BlockCode.NO_FREE_QUOTA,
                "no unencumbered quota available for a borrowed thread "
                f"(need {amount_mcpu} mCPU, free {free} mCPU)",
                now,
                {
                    "need_mcpu": amount_mcpu,
                    "free_mcpu": free,
                    "cap_mcpu": self.cap_mcpu,
                    "floor_total_mcpu": self.floor_total,
                    "loan_total_mcpu": self.loan_total,
                    "holding_loans": [l.to_dict() for l in self.active_loans],
                },
            )
            self._count(BlockCode.NO_FREE_QUOTA)
            return GrantOutcome(False, block=block)

        self._loan_seq += 1
        loan = Loan(
            loan_id=f"loan-{self._loan_seq:05d}",
            container=container,
            pool_id=pool_id,
            thread_id=int(thread_id),
            amount_mcpu=amount_mcpu,
            created_at=now,
        )
        self._loans[loan.loan_id] = loan
        self._thread_index[loan.thread_id] = loan.loan_id
        return GrantOutcome(True, loan=loan)

    def release_thread(self, thread_id: int, now: int, reason: str = "thread_exited") -> Optional[Loan]:
        """Release the loan pinned to a thread that has exited.

        This is the *only* normal release path: task completion alone never
        releases a loan.  Returns the released loan, or ``None`` if the
        thread held no active loan.
        """
        loan_id = self._thread_index.pop(int(thread_id), None)
        if loan_id is None:
            return None
        loan = self._loans[loan_id]
        if loan.state is LoanState.ACTIVE:
            loan.state = LoanState.RELEASED
            loan.released_at = now
            loan.release_reason = reason
        return loan

    def release_loan(self, loan_id: str, now: int, reason: str = "closed") -> Optional[Loan]:
        loan = self._loans.get(loan_id)
        if loan is None:
            return None
        self._thread_index.pop(loan.thread_id, None)
        if loan.state is LoanState.ACTIVE:
            loan.state = LoanState.RELEASED
            loan.released_at = now
            loan.release_reason = reason
        return loan

    # --------------------------------------------------------- floor changes
    def try_increase_floor(self, container: str, delta_mcpu: int, now: int) -> GrantOutcome:
        """Commit more guaranteed floor to ``container``.

        Capacity locked by active borrowing threads is NOT available, so a
        request that would consume loan-encumbered quota is rejected with
        ``LOAN_ENCUMBERED`` (or ``FLOOR_HEADROOM_INSUFFICIENT`` when even the
        unborrowed cap cannot carry the increase).
        """
        delta_mcpu = int(delta_mcpu)
        if delta_mcpu <= 0:
            return GrantOutcome(
                False,
                block=Block(BlockCode.INVALID_QUOTA, "floor delta must be positive", now),
            )
        headroom_without_loans = self.cap_mcpu - self.floor_total
        headroom = headroom_without_loans - self.loan_total
        if delta_mcpu > headroom_without_loans:
            block = Block(
                BlockCode.FLOOR_HEADROOM_INSUFFICIENT,
                f"cannot raise floor for {container!r} by {delta_mcpu} mCPU: "
                f"cap {self.cap_mcpu} already commits {self.floor_total} mCPU "
                f"to floors (headroom {headroom_without_loans})",
                now,
                {
                    "container": container,
                    "delta_mcpu": delta_mcpu,
                    "cap_mcpu": self.cap_mcpu,
                    "floor_total_mcpu": self.floor_total,
                    "headroom_without_loans_mcpu": headroom_without_loans,
                },
            )
            self._count(BlockCode.FLOOR_HEADROOM_INSUFFICIENT)
            return GrantOutcome(False, block=block)
        if delta_mcpu > headroom:
            block = Block(
                BlockCode.LOAN_ENCUMBERED,
                f"cannot count {delta_mcpu} mCPU as the floor of container "
                f"{container!r} yet: {self.loan_total} mCPU is still pinned by "
                f"live borrowing threads; it is releasable only when those "
                f"threads exit",
                now,
                {
                    "container": container,
                    "delta_mcpu": delta_mcpu,
                    "headroom_after_loans_mcpu": headroom,
                    "loan_total_mcpu": self.loan_total,
                    "encumbering_loans": [l.to_dict() for l in self.active_loans],
                },
            )
            self._count(BlockCode.LOAN_ENCUMBERED)
            return GrantOutcome(False, block=block)

        self._floors[container] = self.floor(container) + delta_mcpu
        return GrantOutcome(True)

    # ------------------------------------------------------------- snapshot
    def totals(self) -> dict[str, int]:
        committed = self.floor_total + self.loan_total
        return {
            "cap_mcpu": self.cap_mcpu,
            "floor_total_mcpu": self.floor_total,
            "loan_total_mcpu": self.loan_total,
            "committed_mcpu": committed,
            "ledger_free_mcpu": self.cap_mcpu - committed,
            "overcommit_mcpu": max(0, committed - self.cap_mcpu),
        }
