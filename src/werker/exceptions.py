class StaleClaimReclaimed(Exception):
    """Recorded as the TaskError on a task the reaper reclaimed. Never
    actually raised, just referenced by dotted path in TaskError."""


class TaskCancelled(Exception):
    """Recorded as the TaskError on a task cancelled via werker.api.cancel."""


class TaskTimeout(Exception):
    """A task exceeded its timeout.

    Args:
        message: Description of the expired timeout.
        still_running: Whether a synchronous task may still be executing.
    """

    def __init__(self, message: str, *, still_running: bool = False) -> None:
        super().__init__(message)
        self.still_running = still_running
