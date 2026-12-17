"""Per-task options for werker. Each decorator takes an already-built Task,
so it goes outside @task, and records the option in werker.registry:

    @retry(max_retries=5, on=(SMTPException,))
    @task
    def send_mail(...): ...
"""

from __future__ import annotations

import math
from collections.abc import Callable
from typing import Any

from django.core.exceptions import ImproperlyConfigured
from django.tasks.base import Task

from werker import registry
from werker.models import DeliveryGuarantee

type TaskDecorator = Callable[[Task[..., Any]], Task[..., Any]]


def at_most_once(task: Task[..., Any]) -> Task[..., Any]:
    """Keep a @task at AT_MOST_ONCE delivery even when combined with @retry.

    Failed and stale attempts are terminal. See werker.models.DeliveryGuarantee.

    Usage:
        @at_most_once
        @task
        def charge_customer(...): ...

    Args:
        task: A Django task decorated with @task.

    Returns:
        The task with at-most-once delivery configured.
    """
    registry.mark_at_most_once(task.module_path)
    return task


def at_least_once(task: Task[..., Any]) -> Task[..., Any]:
    """Allow failed or stale attempts to retry within the task's retry budget.

    Args:
        task: A Django task decorated with @task.

    Returns:
        The task with at-least-once delivery configured.
    """
    registry.set_policy(task.module_path, delivery=DeliveryGuarantee.AT_LEAST_ONCE)
    return task


def retry(
    *,
    max_retries: int | None = None,
    on: type[BaseException] | tuple[type[BaseException], ...] | None = None,
    backoff_base: float | None = None,
    backoff_max: float | None = None,
    jitter: bool | None = None,
) -> TaskDecorator:
    """Overrides the backend's retry options for one task. `on` limits
    retries to these exception types; anything else fails immediately.
    Also opts the task into at-least-once delivery unless @at_most_once was
    applied explicitly. Unset arguments fall back to the backend's OPTIONS."""
    if max_retries is not None and (
        not isinstance(max_retries, int) or isinstance(max_retries, bool) or max_retries < 0
    ):
        raise ImproperlyConfigured("retry(max_retries=...) must be zero or greater.")
    for name, value in (("backoff_base", backoff_base), ("backoff_max", backoff_max)):
        if value is not None and (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(value)
            or value <= 0
        ):
            raise ImproperlyConfigured(
                f"retry({name}=...) must be finite and greater than zero."
            )
    retry_on = (on,) if isinstance(on, type) else on
    if retry_on is not None and not all(
        isinstance(exc, type) and issubclass(exc, BaseException) for exc in retry_on
    ):
        raise ImproperlyConfigured("retry(on=...) must be exception classes.")

    def decorate(task: Task[..., Any]) -> Task[..., Any]:
        changes: dict[str, Any] = {
            "max_retries": max_retries,
            "retry_on": retry_on,
            "backoff_base": backoff_base,
            "backoff_max": backoff_max,
            "jitter": jitter,
        }
        registry.set_policy(
            task.module_path, **{k: v for k, v in changes.items() if v is not None}
        )
        if registry.policy_for(task.module_path).delivery is None:
            registry.set_policy(
                task.module_path, delivery=DeliveryGuarantee.AT_LEAST_ONCE
            )
        return task

    return decorate


def timeout(seconds: float) -> TaskDecorator:
    """Fails an attempt that runs longer than `seconds`, then retries it per
    the retry policy. Overrides the backend's TASK_TIMEOUT option.

    An async task is cancelled cleanly. A sync task's thread can't be
    killed: it is abandoned and keeps running until the function returns.
    A timed-out sync attempt fails permanently to avoid overlapping retries.
    An at-most-once task is never retried after a timeout."""
    if (
        isinstance(seconds, bool)
        or not isinstance(seconds, (int, float))
        or not math.isfinite(seconds)
        or seconds <= 0
    ):
        raise ImproperlyConfigured("timeout(seconds=...) must be finite and greater than zero.")

    def decorate(task: Task[..., Any]) -> Task[..., Any]:
        registry.set_policy(task.module_path, timeout=float(seconds))
        return task

    return decorate


def unique(
    task: Task[..., Any] | None = None, *, key: Callable[..., Any] | None = None
) -> Any:
    """Prevents duplicate queued work: while a task with the same key is
    READY or RUNNING (including waiting for a retry), enqueueing it again
    returns the existing result instead of adding a row. Once it has
    finished, it can be enqueued again.

    The key defaults to the task's arguments. `key` receives the task's
    arguments and returns the key to dedupe on:

        @unique
        @task
        def rebuild_index(): ...

        @unique(key=lambda user_id, **_: user_id)
        @task
        def sync_user(user_id, force=False): ...
    """
    if key is not None and not callable(key):
        raise ImproperlyConfigured("unique(key=...) must be callable.")

    def decorate(task: Task[..., Any]) -> Task[..., Any]:
        registry.set_policy(task.module_path, unique=key or True)
        return task

    return decorate(task) if task is not None else decorate


_RATE_UNITS = {"s": 1, "m": 60, "h": 3600}


def parse_rate(rate: str) -> tuple[float, float]:
    """'10/m' -> (tokens per second, burst size of 10)."""
    try:
        count_text, unit = rate.replace(" ", "").split("/")
        count = float(count_text)
        seconds = _RATE_UNITS[unit]
    except (AttributeError, ValueError, KeyError):
        raise ImproperlyConfigured(
            f"rate_limit(rate={rate!r}) must look like '10/s', '100/m' or '1000/h'."
        ) from None
    if not math.isfinite(count) or count <= 0:
        raise ImproperlyConfigured("rate_limit(rate=...) must allow at least one run.")
    return count / seconds, count


def rate_limit(
    *, rate: str | None = None, burst: int | None = None, concurrency: int | None = None
) -> TaskDecorator:
    """Limits a task across all workers.

    `rate` ('10/s', '100/m', '1000/h') is a token bucket: up to `burst`
    runs at once (default: the count in `rate`), refilled evenly over the
    period. `concurrency` caps how many run at the same time. Waiting tasks
    stay READY and are not counted as attempts."""
    if rate is None and concurrency is None:
        raise ImproperlyConfigured("rate_limit() needs rate=, concurrency=, or both.")
    changes: dict[str, Any] = {}
    if rate is not None:
        per_second, default_burst = parse_rate(rate)
        if burst is not None and (
            isinstance(burst, bool) or not isinstance(burst, int) or burst < 1
        ):
            raise ImproperlyConfigured("rate_limit(burst=...) must be a positive integer.")
        changes["rate"] = per_second
        changes["rate_capacity"] = float(burst if burst is not None else default_burst)
    if concurrency is not None:
        if isinstance(concurrency, bool) or not isinstance(concurrency, int) or concurrency < 1:
            raise ImproperlyConfigured("rate_limit(concurrency=...) must be at least 1.")
        changes["concurrency"] = concurrency

    def decorate(task: Task[..., Any]) -> Task[..., Any]:
        registry.set_policy(task.module_path, **changes)
        return task

    return decorate
