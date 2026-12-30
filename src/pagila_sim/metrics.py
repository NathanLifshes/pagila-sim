"""Low-overhead latency percentile, rolling TPS, and error tracking."""

from __future__ import annotations

import math
import random
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any


def _percentile(sorted_vals: list[float], pct: float) -> float | None:
    if not sorted_vals:
        return None
    if len(sorted_vals) == 1:
        return round(sorted_vals[0], 3)
    k = (len(sorted_vals) - 1) * (pct / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return round(sorted_vals[int(k)], 3)
    d = sorted_vals[f] + (sorted_vals[c] - sorted_vals[f]) * (k - f)
    return round(d, 3)


@dataclass
class OpAccumulator:
    """Bounded reservoir accumulator for one operation type."""

    max_samples: int = 20_000
    count: int = 0
    errors: int = 0
    total_ms: float = 0.0
    min_ms: float | None = None
    max_ms: float | None = None
    samples: list[float] = field(default_factory=list)
    _rng: random.Random = field(default_factory=lambda: random.Random(7), repr=False)

    def record_success(self, latency_ms: float) -> None:
        self.count += 1
        self.total_ms += latency_ms
        if self.min_ms is None or latency_ms < self.min_ms:
            self.min_ms = latency_ms
        if self.max_ms is None or latency_ms > self.max_ms:
            self.max_ms = latency_ms

        if len(self.samples) < self.max_samples:
            self.samples.append(latency_ms)
        else:
            j = self._rng.randint(0, self.count - 1)
            if j < self.max_samples:
                self.samples[j] = latency_ms

    def record_error(self) -> None:
        self.errors += 1

    def snapshot(self) -> dict[str, Any]:
        sorted_vals = sorted(self.samples)
        avg_ms = round(self.total_ms / self.count, 3) if self.count else None
        return {
            "count": self.count,
            "errors": self.errors,
            "avg_ms": avg_ms,
            "p50_ms": _percentile(sorted_vals, 50),
            "p95_ms": _percentile(sorted_vals, 95),
            "p99_ms": _percentile(sorted_vals, 99),
            "min_ms": round(self.min_ms, 3) if self.min_ms is not None else None,
            "max_ms": round(self.max_ms, 3) if self.max_ms is not None else None,
        }


class MetricsTracker:
    """Tracks run-wide totals, sliding-window live TPS/latency, and recent Postgres errors."""

    def __init__(self, window_seconds: float = 5.0, max_errors: int = 30) -> None:
        self.window_seconds = window_seconds
        self.started_monotonic = time.monotonic()
        self.overall = OpAccumulator(max_samples=40_000)
        self.by_op: dict[str, OpAccumulator] = {}
        self._recent_events: deque[tuple[float, str, float, bool]] = deque()
        self._recent_errors: deque[dict[str, Any]] = deque(maxlen=max_errors)
        self._error_counts: dict[str, int] = {}

    def record_success(self, op_name: str, latency_ms: float) -> None:
        now = time.monotonic()
        self.overall.record_success(latency_ms)
        acc = self.by_op.get(op_name)
        if acc is None:
            acc = OpAccumulator()
            self.by_op[op_name] = acc
        acc.record_success(latency_ms)
        self._recent_events.append((now, op_name, latency_ms, True))
        self._prune_window(now)

    def record_error(
        self,
        op_name: str,
        *,
        sqlstate: str | None,
        message: str,
    ) -> None:
        now = time.monotonic()
        self.overall.record_error()
        acc = self.by_op.get(op_name)
        if acc is None:
            acc = OpAccumulator()
            self.by_op[op_name] = acc
        acc.record_error()
        self._recent_events.append((now, op_name, 0.0, False))
        self._prune_window(now)

        key = f"{op_name}:{sqlstate or 'ERR'}"
        self._error_counts[key] = self._error_counts.get(key, 0) + 1
        first_line = message.strip().splitlines()[0] if message else "Unknown error"
        self._recent_errors.appendleft(
            {
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "operation": op_name,
                "sqlstate": sqlstate or "ERR",
                "message": first_line[:240],
                "occurrences": self._error_counts[key],
            }
        )

    def _prune_window(self, now: float) -> None:
        cutoff = now - self.window_seconds
        while self._recent_events and self._recent_events[0][0] < cutoff:
            self._recent_events.popleft()

    def live_snapshot(self) -> dict[str, Any]:
        """Return rolling-window TPS/latencies plus cumulative totals."""
        now = time.monotonic()
        self._prune_window(now)
        elapsed = max(0.001, now - self.started_monotonic)
        effective_window = min(elapsed, self.window_seconds)

        window_latencies: list[float] = []
        window_errors = 0
        for _, _, lat, ok in self._recent_events:
            if ok:
                window_latencies.append(lat)
            else:
                window_errors += 1

        window_latencies.sort()
        live_tps = round(len(window_latencies) / effective_window, 2)
        live_err_ps = round(window_errors / effective_window, 2)

        overall_snap = self.overall.snapshot()
        overall_snap["tps"] = round(self.overall.count / elapsed, 2)

        return {
            "elapsed_seconds": round(elapsed, 1),
            "window": {
                "seconds": round(effective_window, 1),
                "tps": live_tps,
                "errors_per_sec": live_err_ps,
                "p50_ms": _percentile(window_latencies, 50),
                "p95_ms": _percentile(window_latencies, 95),
                "p99_ms": _percentile(window_latencies, 99),
            },
            "overall": overall_snap,
            "operations": {
                name: acc.snapshot() for name, acc in sorted(self.by_op.items())
            },
            "recent_errors": list(self._recent_errors),
        }

    def final_summary(self) -> dict[str, Any]:
        """Return final cumulative summary for run persistence and exports."""
        elapsed = max(0.001, time.monotonic() - self.started_monotonic)
        overall_snap = self.overall.snapshot()
        overall_snap["tps"] = round(self.overall.count / elapsed, 2)
        return {
            "elapsed_seconds": round(elapsed, 3),
            "overall": overall_snap,
            "operations": {
                name: acc.snapshot() for name, acc in sorted(self.by_op.items())
            },
            "recent_errors": list(self._recent_errors),
        }
