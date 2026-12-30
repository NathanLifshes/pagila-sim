"""Tests for latency percentile metrics and error tracking."""

from pagila_sim.metrics import MetricsTracker


def test_metrics_percentiles_and_errors() -> None:
    tracker = MetricsTracker(window_seconds=5.0)
    for ms in range(1, 101):
        tracker.record_success("browse_films", float(ms))
    tracker.record_error(
        "checkout",
        sqlstate="23514",
        message='no partition of relation "payment" found for row',
    )

    live = tracker.live_snapshot()
    assert live["overall"]["count"] == 100
    assert live["overall"]["errors"] == 1
    assert 49.0 <= live["overall"]["p50_ms"] <= 51.0
    assert 94.0 <= live["overall"]["p95_ms"] <= 96.0
    assert 98.0 <= live["overall"]["p99_ms"] <= 100.0
    assert live["operations"]["checkout"]["errors"] == 1
    assert live["recent_errors"][0]["sqlstate"] == "23514"
