"""Retry policy with explicit permanent failure classification."""
from dataclasses import dataclass
import time
from typing import Callable, TypeVar

T = TypeVar("T")


class PermanentStageError(RuntimeError):
    """A non-transient failure (for example, a data quality rejection)."""


@dataclass(frozen=True)
class RetryPolicy:
    max_retries: int = 0
    delay_seconds: float = 0

    def __post_init__(self):
        if self.max_retries < 0 or self.delay_seconds < 0:
            raise ValueError("Retry limits and delay must be non-negative.")

    def execute(self, operation: Callable[[int], T], on_retry=None) -> T:
        for attempt in range(1, self.max_retries + 2):
            try:
                return operation(attempt)
            except PermanentStageError:
                raise
            except Exception:
                if attempt > self.max_retries:
                    raise
                if on_retry:
                    on_retry(attempt + 1)
                if self.delay_seconds:
                    time.sleep(self.delay_seconds)
        raise AssertionError("unreachable")
