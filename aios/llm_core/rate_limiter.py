"""Thread-safe, non-blocking admission for model API quota groups."""

import time
from collections import deque
from dataclasses import dataclass, field
from math import isfinite
from threading import Lock
from typing import Callable, Literal


WINDOW_SECONDS = 60


@dataclass(frozen=True)
class QuotaConfig:
    rpm: int
    tpm: int
    request_burst: int
    token_burst: int
    max_concurrency: int
    rolling_window: bool = True
    window_slack_seconds: float = 0.25

    def __post_init__(self):
        for name in ("rpm", "tpm", "request_burst", "token_burst", "max_concurrency"):
            value = getattr(self, name)
            if type(value) is not int or value < 1:
                raise ValueError(f"{name} must be a positive integer")
        if type(self.rolling_window) is not bool:
            raise ValueError("rolling_window must be a boolean")
        slack = self.window_slack_seconds
        if type(slack) not in (int, float) or not isfinite(slack) or slack < 0:
            raise ValueError("window_slack_seconds must be finite and nonnegative")


@dataclass(frozen=True, eq=False)
class Permit:
    group: str


WaitReason = Literal["rpm", "tpm", "concurrency", "cooldown"]


@dataclass(frozen=True)
class Wait:
    """Retry at or after retry_at, and on release if concurrency is a reason."""

    reasons: tuple[WaitReason, ...]
    retry_at: float | None


@dataclass(frozen=True)
class Rejected:
    max_token_budget: int


@dataclass
class _Bucket:
    capacity: int
    per_minute: int
    balance: float = field(init=False)

    def __post_init__(self):
        self.balance = float(self.capacity)

    def refill(self, elapsed: float) -> None:
        self.balance = min(self.capacity, self.balance + elapsed * self.per_minute / WINDOW_SECONDS)

    def delay(self, cost: int) -> float:
        return max(0.0, cost - self.balance) * WINDOW_SECONDS / self.per_minute


class _Group:
    def __init__(self, config: QuotaConfig, now: float):
        self.config = config
        self.window_seconds = WINDOW_SECONDS + config.window_slack_seconds
        self.requests = _Bucket(config.request_burst, config.rpm)
        self.tokens = _Bucket(config.token_burst, config.tpm)
        self.updated_at = now
        self.cooldown_until = now
        self.active: set[Permit] = set()
        self.window: deque[tuple[float, int]] = deque()
        self.window_tokens = 0
        self.lock = Lock()

    def advance(self, now: float) -> None:
        elapsed = now - self.updated_at
        self.requests.refill(elapsed)
        self.tokens.refill(elapsed)
        self.updated_at = now
        while self.window and self.window[0][0] + self.window_seconds <= now:
            _, tokens = self.window.popleft()
            self.window_tokens -= tokens

    def window_deadlines(self, budget: int) -> tuple[float | None, float | None]:
        request_at = None
        if len(self.window) >= self.config.rpm:
            request_at = self.window[0][0] + self.window_seconds

        token_at = None
        excess = self.window_tokens + budget - self.config.tpm
        if excess > 0:
            for admitted_at, tokens in self.window:
                excess -= tokens
                if excess <= 0:
                    token_at = admitted_at + self.window_seconds
                    break
        return request_at, token_at


class RateLimiter:
    """A permit covers one API attempt, charged using its reserved token budget."""

    def __init__(self, groups: dict[str, QuotaConfig], *, clock: Callable[[], float] = time.monotonic):
        self._clock = clock
        now = clock()
        self._groups = {name: _Group(config, now) for name, config in groups.items()}

    def try_acquire(self, group: str, token_budget: int) -> Permit | Wait | Rejected:
        """Check and debit all quotas atomically. Times use the injected monotonic clock."""
        if type(token_budget) is not int or token_budget < 1:
            raise ValueError("token_budget must be a positive integer")
        state = self._groups[group]
        config = state.config
        max_budget = min(config.token_burst, config.tpm) if config.rolling_window else config.token_burst
        if token_budget > max_budget:
            return Rejected(max_token_budget=max_budget)

        with state.lock:
            now = self._clock()
            state.advance(now)
            reasons: list[WaitReason] = []
            deadlines = []
            if state.cooldown_until > now:
                reasons.append("cooldown")
                deadlines.append(state.cooldown_until)

            request_at, token_at = (
                state.window_deadlines(token_budget) if config.rolling_window else (None, None)
            )
            request_delay = state.requests.delay(1)
            token_delay = state.tokens.delay(token_budget)
            if request_delay or request_at is not None:
                reasons.append("rpm")
                deadlines.append(max(now + request_delay, request_at if request_at is not None else now))
            if token_delay or token_at is not None:
                reasons.append("tpm")
                deadlines.append(max(now + token_delay, token_at if token_at is not None else now))
            if len(state.active) >= config.max_concurrency:
                reasons.append("concurrency")
            if reasons:
                return Wait(tuple(reasons), max(deadlines, default=None))

            permit = Permit(group)
            state.requests.balance -= 1
            state.tokens.balance -= token_budget
            if config.rolling_window:
                state.window.append((now, token_budget))
                state.window_tokens += token_budget
            state.active.add(permit)
            return permit

    def defer(self, group: str, retry_at: float) -> None:
        """Extend this quota group's cooldown using an absolute monotonic time."""
        if not isfinite(retry_at):
            raise ValueError("retry_at must be finite")
        state = self._groups[group]
        with state.lock:
            state.cooldown_until = max(state.cooldown_until, retry_at)

    def release(self, permit: Permit, *, retry_at: float | None = None) -> bool:
        """Release an active permit once, optionally applying a cooldown atomically."""
        if retry_at is not None and not isfinite(retry_at):
            raise ValueError("retry_at must be finite")
        state = self._groups.get(permit.group)
        if state is None:
            return False
        with state.lock:
            if permit not in state.active:
                return False
            if retry_at is not None:
                state.cooldown_until = max(state.cooldown_until, retry_at)
            state.active.remove(permit)
            return True
