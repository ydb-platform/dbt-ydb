import math
from dataclasses import dataclass
from typing import Optional

from dbt_common.dataclass_schema import ValidationError, dbtClassMixin
from ydb import BackoffSettings, RetrySettings


class CappedBackoff(BackoffSettings):
    def __init__(self, initial_delay: float, max_delay: float):
        # The SDK ceiling counts doublings. Use a separate slot at the cap
        # to keep SDK jitter even when max_delay isn't a power-of-two multiple.
        ceiling = math.floor(math.log2(max_delay) - math.log2(initial_delay))
        super().__init__(ceiling=ceiling, slot_duration=initial_delay)
        self._cap = BackoffSettings(slot_duration=max_delay)

    def calc_timeout(self, retry_number: int) -> float:
        if retry_number > self.ceiling:
            return self._cap.calc_timeout(0)
        return super().calc_timeout(retry_number)


@dataclass
class BackoffConfig(dbtClassMixin):
    initial_delay: float
    max_delay: float

    def to_settings(self) -> BackoffSettings:
        return CappedBackoff(self.initial_delay, self.max_delay)


@dataclass
class RetryConfig(dbtClassMixin):
    max_retries: Optional[int] = None
    fast_backoff: Optional[BackoffConfig] = None
    slow_backoff: Optional[BackoffConfig] = None

    def validate_values(self) -> None:
        if self.max_retries is not None and self.max_retries < 0:
            raise ValidationError("retry.max_retries must be non-negative")
        for name, backoff in (
            ("fast_backoff", self.fast_backoff),
            ("slow_backoff", self.slow_backoff),
        ):
            if backoff is None:
                continue
            if not (0 < backoff.initial_delay <= backoff.max_delay < math.inf):
                raise ValidationError(
                    f"retry.{name} requires finite delays with 0 < initial_delay <= max_delay"
                )

    def to_settings(self) -> RetrySettings:
        settings = RetrySettings()
        if self.max_retries is not None:
            settings.max_retries = self.max_retries
        if self.fast_backoff is not None:
            settings.with_fast_backoff(self.fast_backoff.to_settings())
        if self.slow_backoff is not None:
            settings.with_slow_backoff(self.slow_backoff.to_settings())
        return settings
