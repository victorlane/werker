"""Database routing for Werker's own models."""

from django.db import models, router
from typing_extensions import TypeVar

_ModelT = TypeVar("_ModelT", bound=models.Model)


class PrimaryManager(models.Manager[_ModelT]):
    """Default manager that reads from the primary database.

    Queue state must be read-your-writes consistent: a claim, heartbeat, or
    result update must never be decided from a lagging replica. Explicit
    ``using()``/``db_manager()`` calls are left untouched.
    """

    def get_queryset(self) -> models.QuerySet[_ModelT]:
        """Return a queryset pinned to the primary write alias."""
        queryset = super().get_queryset()
        if self._db is None:
            hints = getattr(self, "_hints", {})
            return queryset.using(router.db_for_write(self.model, **hints))
        return queryset