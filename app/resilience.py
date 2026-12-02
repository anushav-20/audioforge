"""Synchronous retry-with-backoff and circuit breaker for AI provider calls (workers are sync)."""
import random
import time
from collections.abc import Callable
from typing import TypeVar

import httpx

from .config import get_settings

T = TypeVar("T")


class ProviderError(Exception):
    def __init__(self, message: str, *, retryable: bool = False):
        super().__init__(message)
        self.retryable = retryable


class CircuitOpenError(ProviderError):
    def __init__(self, name: str):
        super().__init__(f"{name} circuit is open", retryable=True)  # transient from the pipeline's point of view


class CircuitBreaker:
    def __init__(self, name: str, threshold: int = 5, reset_seconds: float = 30.0, clock: Callable[[], float] = time.monotonic):
        self.name, self.threshold, self.reset, self._clock = name, threshold, reset_seconds, clock
        self.failures, self.opened_at, self._probing = 0, None, False

    @property
    def state(self) -> str:
        if self.opened_at is None:
            return "closed"
        return "half_open" if self._clock() - self.opened_at >= self.reset else "open"

    def allow(self) -> bool:
        s = self.state
        if s == "closed":
            return True
        if s == "half_open" and not self._probing:
            self._probing = True
            return True
        return False

    def success(self):
        self.failures, self.opened_at, self._probing = 0, None, False

    def failure(self):
        self._probing = False
        self.failures += 1
        if self.failures >= self.threshold or self.opened_at is not None:
            self.opened_at = self._clock()


_breakers: dict[str, CircuitBreaker] = {}


def breaker(name: str) -> CircuitBreaker:
    return _breakers.setdefault(name, CircuitBreaker(name))


def reset_breakers():
    _breakers.clear()


def call_provider(name: str, fn: Callable[[], T], *, retries: int | None = None, base_delay: float = 0.5, max_delay: float = 8.0,
                  sleep: Callable[[float], None] = time.sleep) -> T:
    retries = get_settings().provider_max_retries if retries is None else retries
    b = breaker(name)
    if not b.allow():
        raise CircuitOpenError(name)
    last: Exception | None = None
    for attempt in range(retries + 1):
        try:
            result = fn()
        except ProviderError as exc:
            if not exc.retryable:
                b.success()
                raise
            last = exc
        except (httpx.TransportError, TimeoutError) as exc:
            last = exc
        else:
            b.success()
            return result
        if attempt < retries:
            sleep(min(max_delay, base_delay * 2**attempt) * (0.5 + random.random() / 2))
    b.failure()
    raise ProviderError(f"{name} failed after {retries + 1} attempts: {last!r}", retryable=True)
