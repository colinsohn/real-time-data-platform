"""Flow control primitives: token-bucket producer rate limiting, bounded prefetch queues
with hysteresis, and lag/latency-driven backpressure control."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
import json
import math
import threading
import time
from typing import Any, Callable, Deque, Dict, List, Optional, Tuple


@dataclass(frozen=True)
class RateLimitDecision:
    """Result of attempting to acquire tokens from a rate limiter."""

    allowed: bool
    remaining_tokens: float
    retry_after_sec: float
    limiting_scope: str = ""


class TokenBucketRateLimiter:
    """Thread-safe token-bucket rate limiter with injectable monotonic clock."""

    def __init__(
        self,
        rate_per_sec: float,
        burst_capacity: float,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if not math.isfinite(rate_per_sec) or rate_per_sec <= 0.0:
            raise ValueError("rate_per_sec must be finite and > 0")
        if not math.isfinite(burst_capacity) or burst_capacity < 1.0:
            raise ValueError("burst_capacity must be finite and >= 1.0")
        self.rate_per_sec = float(rate_per_sec)
        self.burst_capacity = float(burst_capacity)
        self._clock = clock
        self._lock = threading.Lock()
        self._tokens = float(burst_capacity)
        self._last_refill = float(clock())
        self._allowed_count = 0
        self._throttled_count = 0

    def _refill_locked(self, now: float) -> None:
        elapsed = max(0.0, now - self._last_refill)
        if elapsed > 0.0:
            self._tokens = min(
                self.burst_capacity,
                self._tokens + elapsed * self.rate_per_sec,
            )
            self._last_refill = now

    def try_acquire(self, tokens: float = 1.0) -> RateLimitDecision:
        """Attempt to consume `tokens` immediately without blocking."""
        if not math.isfinite(tokens) or tokens <= 0.0:
            raise ValueError("tokens must be finite and > 0")
        if tokens > self.burst_capacity:
            raise ValueError("requested tokens exceed burst_capacity")
        with self._lock:
            now = float(self._clock())
            self._refill_locked(now)
            if self._tokens >= tokens:
                self._tokens -= tokens
                self._allowed_count += 1
                return RateLimitDecision(
                    allowed=True,
                    remaining_tokens=self._tokens,
                    retry_after_sec=0.0,
                )
            deficit = tokens - self._tokens
            retry_after = deficit / self.rate_per_sec
            self._throttled_count += 1
            return RateLimitDecision(
                allowed=False,
                remaining_tokens=self._tokens,
                retry_after_sec=retry_after,
                limiting_scope="bucket",
            )

    def metrics(self) -> Dict[str, Any]:
        with self._lock:
            self._refill_locked(float(self._clock()))
            return {
                "rate_per_sec": self.rate_per_sec,
                "burst_capacity": self.burst_capacity,
                "tokens_available": round(self._tokens, 4),
                "allowed_count": self._allowed_count,
                "throttled_count": self._throttled_count,
            }


class TenantRateLimiter:
    """Two-tier fair rate limiter enforcing global cluster and per-tenant token buckets atomically.

    Guarantees noisy-neighbor isolation: a rejected tenant never consumes global tokens,
    and a global saturation rejection never consumes the tenant's bucket.
    """

    def __init__(
        self,
        global_rate_per_sec: float,
        global_burst: float,
        per_tenant_rate_per_sec: float,
        per_tenant_burst: float,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if not math.isfinite(global_rate_per_sec) or global_rate_per_sec <= 0.0:
            raise ValueError("global_rate_per_sec must be finite and > 0")
        if not math.isfinite(global_burst) or global_burst < 1.0:
            raise ValueError("global_burst must be finite and >= 1.0")
        if not math.isfinite(per_tenant_rate_per_sec) or per_tenant_rate_per_sec <= 0.0:
            raise ValueError("per_tenant_rate_per_sec must be finite and > 0")
        if not math.isfinite(per_tenant_burst) or per_tenant_burst < 1.0:
            raise ValueError("per_tenant_burst must be finite and >= 1.0")
        self.global_rate_per_sec = float(global_rate_per_sec)
        self.global_burst = float(global_burst)
        self.per_tenant_rate_per_sec = float(per_tenant_rate_per_sec)
        self.per_tenant_burst = float(per_tenant_burst)
        self._clock = clock
        self._lock = threading.Lock()
        now = float(clock())
        self._global_tokens = self.global_burst
        self._global_last_refill = now
        self._tenant_state: Dict[str, List[float]] = {}
        self._allowed_by_tenant: Dict[str, int] = {}
        self._throttled_by_tenant: Dict[str, int] = {}
        self._global_throttled = 0

    def try_acquire(self, tenant_id: str, tokens: float = 1.0) -> RateLimitDecision:
        if not tenant_id or not isinstance(tenant_id, str):
            raise ValueError("tenant_id must be a non-empty string")
        if not math.isfinite(tokens) or tokens <= 0.0:
            raise ValueError("tokens must be finite and > 0")
        if tokens > self.per_tenant_burst or tokens > self.global_burst:
            raise ValueError("requested tokens exceed burst capacity")

        with self._lock:
            now = float(self._clock())
            g_elapsed = max(0.0, now - self._global_last_refill)
            if g_elapsed > 0.0:
                self._global_tokens = min(
                    self.global_burst,
                    self._global_tokens + g_elapsed * self.global_rate_per_sec,
                )
                self._global_last_refill = now

            t_state = self._tenant_state.get(tenant_id)
            if t_state is None:
                t_state = [self.per_tenant_burst, now]
                self._tenant_state[tenant_id] = t_state
            else:
                t_elapsed = max(0.0, now - t_state[1])
                if t_elapsed > 0.0:
                    t_state[0] = min(
                        self.per_tenant_burst,
                        t_state[0] + t_elapsed * self.per_tenant_rate_per_sec,
                    )
                    t_state[1] = now

            # Check both buckets BEFORE mutating either (atomic two-tier check).
            if t_state[0] < tokens:
                retry_after = (tokens - t_state[0]) / self.per_tenant_rate_per_sec
                self._throttled_by_tenant[tenant_id] = (
                    self._throttled_by_tenant.get(tenant_id, 0) + 1
                )
                return RateLimitDecision(
                    allowed=False,
                    remaining_tokens=t_state[0],
                    retry_after_sec=retry_after,
                    limiting_scope=f"tenant:{tenant_id}",
                )
            if self._global_tokens < tokens:
                retry_after = (tokens - self._global_tokens) / self.global_rate_per_sec
                self._global_throttled += 1
                self._throttled_by_tenant[tenant_id] = (
                    self._throttled_by_tenant.get(tenant_id, 0) + 1
                )
                return RateLimitDecision(
                    allowed=False,
                    remaining_tokens=self._global_tokens,
                    retry_after_sec=retry_after,
                    limiting_scope="global",
                )

            t_state[0] -= tokens
            self._global_tokens -= tokens
            self._allowed_by_tenant[tenant_id] = (
                self._allowed_by_tenant.get(tenant_id, 0) + 1
            )
            return RateLimitDecision(
                allowed=True,
                remaining_tokens=min(t_state[0], self._global_tokens),
                retry_after_sec=0.0,
            )

    def metrics(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "global_rate_per_sec": self.global_rate_per_sec,
                "global_burst": self.global_burst,
                "per_tenant_rate_per_sec": self.per_tenant_rate_per_sec,
                "per_tenant_burst": self.per_tenant_burst,
                "global_tokens_available": round(self._global_tokens, 4),
                "global_throttled_count": self._global_throttled,
                "allowed_by_tenant": dict(sorted(self._allowed_by_tenant.items())),
                "throttled_by_tenant": dict(sorted(self._throttled_by_tenant.items())),
            }


def estimate_record_bytes(item: Any) -> int:
    """Estimate serialized UTF-8 byte footprint for bounded queue accounting."""
    if isinstance(item, bytes):
        return max(1, len(item))
    if isinstance(item, str):
        return max(1, len(item.encode("utf-8")))
    if hasattr(item, "value") and isinstance(getattr(item, "value"), dict):
        return max(1, len(json.dumps(item.value, sort_keys=True, separators=(",", ":")).encode("utf-8")))
    try:
        return max(1, len(json.dumps(item, sort_keys=True, separators=(",", ":")).encode("utf-8")))
    except TypeError:
        return max(1, len(repr(item).encode("utf-8")))


class BoundedPrefetchQueue:
    """Bounded FIFO prefetch buffer enforcing hard record & byte caps with high/low-water hysteresis."""

    def __init__(
        self,
        max_records: int,
        max_bytes: int,
        high_water_ratio: float = 0.80,
        low_water_ratio: float = 0.40,
    ) -> None:
        if max_records <= 0:
            raise ValueError("max_records must be >= 1")
        if max_bytes <= 0:
            raise ValueError("max_bytes must be >= 1")
        if not (0.0 < low_water_ratio < high_water_ratio <= 1.0):
            raise ValueError("water ratios must satisfy 0 < low_water_ratio < high_water_ratio <= 1.0")
        self.max_records = int(max_records)
        self.max_bytes = int(max_bytes)
        self.high_water_ratio = float(high_water_ratio)
        self.low_water_ratio = float(low_water_ratio)
        self._lock = threading.Lock()
        self._queue: Deque[Tuple[Any, int]] = deque()
        self._current_bytes = 0
        self._paused = False
        self._peak_records = 0
        self._peak_bytes = 0
        self._enqueued_total = 0
        self._dequeued_total = 0
        self._backpressure_rejects = 0
        self._pause_transitions = 0
        self._resume_transitions = 0

    def _fill_ratio_locked(self) -> float:
        return max(
            len(self._queue) / self.max_records,
            self._current_bytes / self.max_bytes,
        )

    def _update_hysteresis_locked(self) -> None:
        fill = self._fill_ratio_locked()
        if not self._paused and fill >= self.high_water_ratio:
            self._paused = True
            self._pause_transitions += 1
        elif self._paused and fill <= self.low_water_ratio:
            self._paused = False
            self._resume_transitions += 1

    def try_enqueue(self, item: Any, size_bytes: Optional[int] = None) -> bool:
        """Enqueue an item if within hard record and byte limits; otherwise reject with backpressure."""
        sz = estimate_record_bytes(item) if size_bytes is None else int(size_bytes)
        if sz <= 0:
            raise ValueError("size_bytes must be >= 1")
        with self._lock:
            if len(self._queue) + 1 > self.max_records or self._current_bytes + sz > self.max_bytes:
                self._backpressure_rejects += 1
                if not self._paused:
                    self._paused = True
                    self._pause_transitions += 1
                return False
            self._queue.append((item, sz))
            self._current_bytes += sz
            self._enqueued_total += 1
            if len(self._queue) > self._peak_records:
                self._peak_records = len(self._queue)
            if self._current_bytes > self._peak_bytes:
                self._peak_bytes = self._current_bytes
            self._update_hysteresis_locked()
            return True

    def dequeue_batch(
        self,
        max_items: int,
        max_batch_bytes: Optional[int] = None,
    ) -> List[Any]:
        """Drain up to `max_items` (and optional `max_batch_bytes`) in FIFO order."""
        if max_items <= 0:
            raise ValueError("max_items must be >= 1")
        if max_batch_bytes is not None and max_batch_bytes <= 0:
            raise ValueError("max_batch_bytes must be >= 1")
        batch: List[Any] = []
        batch_bytes = 0
        with self._lock:
            while self._queue and len(batch) < max_items:
                next_item, next_sz = self._queue[0]
                if max_batch_bytes is not None and batch and batch_bytes + next_sz > max_batch_bytes:
                    break
                self._queue.popleft()
                self._current_bytes -= next_sz
                batch.append(next_item)
                batch_bytes += next_sz
                self._dequeued_total += 1
            self._update_hysteresis_locked()
        return batch

    @property
    def is_paused(self) -> bool:
        with self._lock:
            return self._paused

    def metrics(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "max_records": self.max_records,
                "max_bytes": self.max_bytes,
                "current_records": len(self._queue),
                "current_bytes": self._current_bytes,
                "fill_ratio": round(self._fill_ratio_locked(), 4),
                "is_paused": self._paused,
                "peak_records": self._peak_records,
                "peak_bytes": self._peak_bytes,
                "enqueued_total": self._enqueued_total,
                "dequeued_total": self._dequeued_total,
                "backpressure_rejects": self._backpressure_rejects,
                "pause_transitions": self._pause_transitions,
                "resume_transitions": self._resume_transitions,
            }


@dataclass(frozen=True)
class BackpressureAction:
    """Control action emitted by LagDrivenBackpressureController."""

    state: str  # "NORMAL" | "THROTTLED" | "SHED_LOAD"
    recommended_batch_size: int
    producer_rate_multiplier: float
    pause_prefetch: bool
    ema_commit_latency_ms: float
    total_lag: int
    max_partition_lag: int
    reason: str


class LagDrivenBackpressureController:
    """Adaptive AIMD backpressure controller driven by consumer lag, sink latency EMA, and prefetch saturation."""

    def __init__(
        self,
        min_batch_size: int = 50,
        max_batch_size: int = 1000,
        initial_batch_size: int = 250,
        target_commit_latency_ms: float = 250.0,
        lag_high_watermark: int = 1000,
        lag_critical_watermark: int = 5000,
        ema_alpha: float = 0.30,
    ) -> None:
        if min_batch_size <= 0 or max_batch_size < min_batch_size:
            raise ValueError("invalid batch size bounds")
        if not (min_batch_size <= initial_batch_size <= max_batch_size):
            raise ValueError("initial_batch_size must be within [min_batch_size, max_batch_size]")
        if target_commit_latency_ms <= 0.0:
            raise ValueError("target_commit_latency_ms must be > 0")
        if lag_high_watermark <= 0 or lag_critical_watermark <= lag_high_watermark:
            raise ValueError("invalid lag watermarks")
        if not (0.0 < ema_alpha <= 1.0):
            raise ValueError("ema_alpha must be in (0, 1]")

        self.min_batch_size = int(min_batch_size)
        self.max_batch_size = int(max_batch_size)
        self.current_batch_size = int(initial_batch_size)
        self.target_commit_latency_ms = float(target_commit_latency_ms)
        self.lag_high_watermark = int(lag_high_watermark)
        self.lag_critical_watermark = int(lag_critical_watermark)
        self.ema_alpha = float(ema_alpha)
        self._ema_latency_ms: Optional[float] = None
        self._state = "NORMAL"

    def evaluate(
        self,
        lag_by_partition: Dict[int, int],
        observed_commit_latency_ms: Optional[float] = None,
        prefetch_paused: bool = False,
    ) -> BackpressureAction:
        """Observe latest sink commit latency and lag snapshot; return next control action."""
        total_lag = sum(max(0, int(v)) for v in lag_by_partition.values())
        max_part_lag = max((max(0, int(v)) for v in lag_by_partition.values()), default=0)

        if observed_commit_latency_ms is not None:
            obs = max(0.0, float(observed_commit_latency_ms))
            if self._ema_latency_ms is None:
                self._ema_latency_ms = obs
            else:
                self._ema_latency_ms = (
                    self.ema_alpha * obs + (1.0 - self.ema_alpha) * self._ema_latency_ms
                )
        ema = self._ema_latency_ms if self._ema_latency_ms is not None else 0.0

        # AIMD batch-size tuning based on warehouse commit latency SLA
        if observed_commit_latency_ms is not None:
            if ema > self.target_commit_latency_ms * 1.25:
                # Multiplicative decrease to protect warehouse latency SLA
                self.current_batch_size = max(
                    self.min_batch_size,
                    int(self.current_batch_size * 0.6),
                )
            elif ema < self.target_commit_latency_ms * 0.80 and total_lag > self.current_batch_size:
                # Additive increase to drain backlog while under latency budget
                step = max(25, (self.max_batch_size - self.min_batch_size) // 10)
                self.current_batch_size = min(
                    self.max_batch_size,
                    self.current_batch_size + step,
                )

        # State transitions with lag/latency/prefetch signals
        if total_lag >= self.lag_critical_watermark or (
            prefetch_paused and ema > self.target_commit_latency_ms * 2.0
        ):
            self._state = "SHED_LOAD"
            rate_mult = 0.25
            pause_prefetch = True
            reason = (
                f"critical_backpressure(total_lag={total_lag}, "
                f"ema_ms={ema:.1f}, prefetch_paused={prefetch_paused})"
            )
        elif (
            total_lag >= self.lag_high_watermark
            or prefetch_paused
            or ema > self.target_commit_latency_ms * 1.25
        ):
            self._state = "THROTTLED"
            rate_mult = 0.60
            pause_prefetch = prefetch_paused
            reason = (
                f"elevated_pressure(total_lag={total_lag}, "
                f"ema_ms={ema:.1f}, prefetch_paused={prefetch_paused})"
            )
        else:
            self._state = "NORMAL"
            rate_mult = 1.0
            pause_prefetch = False
            reason = f"healthy(total_lag={total_lag}, ema_ms={ema:.1f})"

        return BackpressureAction(
            state=self._state,
            recommended_batch_size=self.current_batch_size,
            producer_rate_multiplier=rate_mult,
            pause_prefetch=pause_prefetch,
            ema_commit_latency_ms=round(ema, 3),
            total_lag=total_lag,
            max_partition_lag=max_part_lag,
            reason=reason,
        )
