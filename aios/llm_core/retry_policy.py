"""Retry timing for HTTP model requests rejected with status 429."""

import random
import time
from dataclasses import dataclass
from datetime import timezone
from email.utils import parsedate_to_datetime
from math import isfinite, ldexp, log2


class ModelRateLimited(Exception):
    def __init__(self, headers):
        super().__init__("Model endpoint returned HTTP 429")
        self.headers = {key.lower(): value for key, value in (headers or {}).items()}

    @classmethod
    def from_provider(cls, error):
        # SDK wrappers may replace the HTTP response while chaining the original.
        seen = set()
        current = error
        while current is not None and id(current) not in seen:
            seen.add(id(current))
            response = getattr(current, "response", None)
            for headers in (getattr(response, "headers", None), getattr(current, "headers", None)):
                if headers and retry_after_seconds(headers, time.time()) is not None:
                    return cls(headers)
            current = current.__cause__ or current.__context__
        return cls({})


def retry_after_seconds(headers, now):
    value = next((v for k, v in headers.items() if k.lower() == "retry-after"), None)
    if value is None:
        return None
    try:
        delay = float(value)
    except (TypeError, ValueError):
        try:
            date = parsedate_to_datetime(value)
            if date.tzinfo is None:
                date = date.replace(tzinfo=timezone.utc)
            delay = date.timestamp() - now
        except (TypeError, ValueError, OverflowError, OSError):
            return None
    return max(0.0, delay) if isfinite(delay) else None


@dataclass(frozen=True)
class RetryPolicy:
    max_retries: int = 2
    base_delay_seconds: float = 1
    max_delay_seconds: float = 30

    def __post_init__(self):
        if type(self.max_retries) is not int or self.max_retries < 0:
            raise ValueError("max_retries must be a nonnegative integer")
        for value in (self.base_delay_seconds, self.max_delay_seconds):
            if type(value) not in (int, float) or not isfinite(value) or value <= 0:
                raise ValueError("Retry delays must be finite positive seconds")
        if self.max_delay_seconds < self.base_delay_seconds:
            raise ValueError("max_delay_seconds must be at least base_delay_seconds")

    def delay(self, headers, retries):
        server_delay = retry_after_seconds(headers, time.time())
        if server_delay is not None:
            return server_delay
        if retries >= log2(self.max_delay_seconds) - log2(self.base_delay_seconds):
            upper = self.max_delay_seconds
        else:
            upper = ldexp(self.base_delay_seconds, retries)
        return random.uniform(upper / 2, upper)
