"""Wiring of the ledger lifecycle to real ``threading`` threads.

The simulation uses a virtual clock for reproducibility; this module shows the
same contract against real threads: a borrowed worker opens its loan using
its OS thread id when it starts, and the loan is released from the thread's
final ``finally`` block — i.e. only when the borrowing thread exits.  While
the thread is alive (even if its task has finished and the thread is parked),
the quota stays encumbered.
"""

from __future__ import annotations

import threading
from typing import Callable, Optional

from .coordinator import PodCoordinator


class BorrowedThread:
    """A real daemon thread whose quota borrow is pinned to its lifetime."""

    def __init__(
        self,
        coordinator: PodCoordinator,
        container: str,
        pool_id: str,
        amount_mcpu: int,
        target: Callable[..., None],
        args: tuple = (),
        kwargs: Optional[dict] = None,
    ):
        self.coord = coordinator
        self.container = container
        self.pool_id = pool_id
        self.amount_mcpu = amount_mcpu
        self.target = target
        self.args = args
        self.kwargs = kwargs or {}
        self.thread: Optional[threading.Thread] = None
        self.loan = None
        self.started = threading.Event()
        self.loan_denied_block = None

    def _run(self) -> None:
        ident = threading.get_ident()
        outcome = self.coord.ledger.try_grant_loan(
            self.container, self.pool_id, ident, self.amount_mcpu,
            now=self.coord.now,
        )
        if not outcome.ok:
            self.loan_denied_block = outcome.block
            self.started.set()
            return
        self.loan = outcome.loan
        self.started.set()
        try:
            self.target(*self.args, **self.kwargs)
        finally:
            # Last act of the borrowing thread: release the pinned quota.
            self.coord.notify_thread_exited(ident, now=self.coord.now)

    def start(self) -> "BorrowedThread":
        self.thread = threading.Thread(target=self._run, name="cpu-borrowed-worker",
                                       daemon=True)
        self.thread.start()
        return self

    def join(self, timeout: Optional[float] = None) -> "BorrowedThread":
        if self.thread is not None:
            self.thread.join(timeout)
        return self

    @property
    def ident(self) -> Optional[int]:
        return self.thread.ident if self.thread else None

    @property
    def is_alive(self) -> bool:
        return bool(self.thread and self.thread.is_alive())
