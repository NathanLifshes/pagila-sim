"""Unit tests for PostgreSQL 18 per-backend isolated WAL tracking."""

from pagila_sim.telemetry import (
    BackendWalTracker,
    compute_catalog_pg_delta,
    compute_pg_delta,
    parse_lsn,
)


def _snap(backends: list[dict], *, available: bool = True) -> dict:
    return {
        "available": available,
        "backends": backends,
    }


def test_tracker_seeds_warm_pool_without_counting_old_wal() -> None:
    tracker = BackendWalTracker()
    tracker.seed(
        _snap(
            [
                {
                    "pid": 101,
                    "stats_reset": "2026-12-30 10:00:00+00",
                    "wal_bytes": 50_000,
                    "wal_records": 400,
                    "wal_fpi": 12,
                    "wal_buffers_full": 1,
                }
            ]
        )
    )
    assert tracker.totals() == {
        "wal_bytes": 0,
        "wal_records": 0,
        "wal_fpi": 0,
        "wal_buffers_full": 0,
        "wal_source": "backend",
    }

    tick = tracker.update(
        _snap(
            [
                {
                    "pid": 101,
                    "stats_reset": "2026-12-30 10:00:00+00",
                    "wal_bytes": 58_000,
                    "wal_records": 450,
                    "wal_fpi": 14,
                    "wal_buffers_full": 2,
                }
            ]
        )
    )
    assert tick == {
        "wal_bytes": 8_000,
        "wal_records": 50,
        "wal_fpi": 2,
        "wal_buffers_full": 1,
    }
    assert tracker.totals() == {
        "wal_bytes": 8_000,
        "wal_records": 50,
        "wal_fpi": 2,
        "wal_buffers_full": 1,
        "wal_source": "backend",
    }


def test_tracker_accumulates_deltas_across_ticks_and_new_pids() -> None:
    tracker = BackendWalTracker()
    tracker.seed(
        _snap(
            [
                {
                    "pid": 101,
                    "stats_reset": "r1",
                    "wal_bytes": 1_000,
                    "wal_records": 10,
                    "wal_fpi": 1,
                    "wal_buffers_full": 0,
                }
            ]
        )
    )

    # Tick 1: PID 101 grows, PID 102 spawns fresh (pool scale-up)
    tick1 = tracker.update(
        _snap(
            [
                {
                    "pid": 101,
                    "stats_reset": "r1",
                    "wal_bytes": 2_500,
                    "wal_records": 25,
                    "wal_fpi": 2,
                    "wal_buffers_full": 0,
                },
                {
                    "pid": 102,
                    "stats_reset": "r2",
                    "wal_bytes": 4_000,
                    "wal_records": 30,
                    "wal_fpi": 3,
                    "wal_buffers_full": 1,
                },
            ]
        )
    )
    assert tick1 == {
        "wal_bytes": 5_500,
        "wal_records": 45,
        "wal_fpi": 4,
        "wal_buffers_full": 1,
    }

    # Tick 2: both PIDs grow further
    tick2 = tracker.update(
        _snap(
            [
                {
                    "pid": 101,
                    "stats_reset": "r1",
                    "wal_bytes": 3_000,
                    "wal_records": 30,
                    "wal_fpi": 2,
                    "wal_buffers_full": 0,
                },
                {
                    "pid": 102,
                    "stats_reset": "r2",
                    "wal_bytes": 6_000,
                    "wal_records": 50,
                    "wal_fpi": 5,
                    "wal_buffers_full": 1,
                },
            ]
        )
    )
    assert tick2 == {
        "wal_bytes": 2_500,
        "wal_records": 25,
        "wal_fpi": 2,
        "wal_buffers_full": 0,
    }
    assert tracker.wal_bytes == 8_000
    assert tracker.wal_records == 70
    assert tracker.wal_fpi == 6
    assert tracker.wal_buffers_full == 1


def test_tracker_handles_closed_pids_without_dropping_totals() -> None:
    tracker = BackendWalTracker()
    tracker.seed(_snap([]))

    tracker.update(
        _snap(
            [
                {"pid": 201, "stats_reset": "r1", "wal_bytes": 10_000, "wal_records": 100, "wal_fpi": 4, "wal_buffers_full": 0},
                {"pid": 202, "stats_reset": "r2", "wal_bytes": 5_000, "wal_records": 50, "wal_fpi": 2, "wal_buffers_full": 0},
            ]
        )
    )
    # PID 202 closes and disappears from pg_stat_activity; PID 201 continues writing
    tick = tracker.update(
        _snap(
            [
                {"pid": 201, "stats_reset": "r1", "wal_bytes": 12_000, "wal_records": 120, "wal_fpi": 5, "wal_buffers_full": 1},
            ]
        )
    )
    assert tick == {"wal_bytes": 2_000, "wal_records": 20, "wal_fpi": 1, "wal_buffers_full": 1}
    assert tracker.wal_bytes == 17_000
    assert tracker.wal_records == 170
    assert tracker.wal_fpi == 7
    assert tracker.wal_buffers_full == 1


def test_tracker_handles_pid_reuse_with_new_stats_reset() -> None:
    tracker = BackendWalTracker()
    tracker.seed(
        _snap(
            [
                {"pid": 300, "stats_reset": "old-reset", "wal_bytes": 20_000, "wal_records": 200, "wal_fpi": 5, "wal_buffers_full": 0},
            ]
        )
    )
    tracker.update(
        _snap(
            [
                {"pid": 300, "stats_reset": "old-reset", "wal_bytes": 25_000, "wal_records": 240, "wal_fpi": 6, "wal_buffers_full": 0},
            ]
        )
    )
    # OS reuses PID 300 with a brand-new stats_reset and lower counters
    tick = tracker.update(
        _snap(
            [
                {"pid": 300, "stats_reset": "new-reset", "wal_bytes": 3_500, "wal_records": 30, "wal_fpi": 1, "wal_buffers_full": 0},
            ]
        )
    )
    assert tick == {"wal_bytes": 3_500, "wal_records": 30, "wal_fpi": 1, "wal_buffers_full": 0}
    assert tracker.wal_bytes == 8_500
    assert tracker.wal_records == 70
    assert tracker.wal_fpi == 2


def test_concurrent_workloads_isolate_wal_independently() -> None:
    oltp_tracker = BackendWalTracker()
    catalog_tracker = BackendWalTracker()

    oltp_tracker.seed(
        _snap([{"pid": 11, "stats_reset": "o1", "wal_bytes": 100_000, "wal_records": 500, "wal_fpi": 10, "wal_buffers_full": 0}])
    )
    catalog_tracker.seed(
        _snap([{"pid": 21, "stats_reset": "c1", "wal_bytes": 200_000, "wal_records": 900, "wal_fpi": 20, "wal_buffers_full": 0}])
    )

    oltp_tracker.update(
        _snap([{"pid": 11, "stats_reset": "o1", "wal_bytes": 140_000, "wal_records": 700, "wal_fpi": 13, "wal_buffers_full": 1}])
    )
    catalog_tracker.update(
        _snap([{"pid": 21, "stats_reset": "c1", "wal_bytes": 550_000, "wal_records": 2_400, "wal_fpi": 60, "wal_buffers_full": 4}])
    )

    assert oltp_tracker.totals()["wal_bytes"] == 40_000
    assert oltp_tracker.totals()["wal_fpi"] == 3
    assert catalog_tracker.totals()["wal_bytes"] == 350_000
    assert catalog_tracker.totals()["wal_fpi"] == 40
    assert oltp_tracker.totals()["wal_bytes"] + catalog_tracker.totals()["wal_bytes"] == 390_000


def test_compute_pg_delta_and_catalog_delta_use_backend_wal_and_fallback() -> None:
    before = {
        "database": {
            "xact_commit": 10,
            "xact_rollback": 0,
            "blks_hit": 100,
            "blks_read": 0,
            "tup_inserted": 0,
            "tup_updated": 0,
            "tup_deleted": 0,
            "deadlocks": 0,
            "temp_files": 0,
            "temp_bytes": 0,
        },
        "wal": {"lsn": "0/100000", "lsn_bytes": parse_lsn("0/100000")},
        "tables": [],
    }
    after = {
        "database": {
            "xact_commit": 20,
            "xact_rollback": 0,
            "blks_hit": 200,
            "blks_read": 0,
            "tup_inserted": 50,
            "tup_updated": 5,
            "tup_deleted": 0,
            "deadlocks": 0,
            "temp_files": 0,
            "temp_bytes": 0,
        },
        "wal": {"lsn": "0/200000", "lsn_bytes": parse_lsn("0/200000")},
        "tables": [],
    }

    backend_totals = {
        "wal_bytes": 120_000,
        "wal_records": 900,
        "wal_fpi": 11,
        "wal_buffers_full": 2,
        "wal_source": "backend",
    }

    oltp_delta = compute_pg_delta(before, after, backend_wal_totals=backend_totals)
    assert oltp_delta["wal_bytes"] == 120_000
    assert oltp_delta["wal_records"] == 900
    assert oltp_delta["wal_fpi"] == 11
    assert oltp_delta["wal_buffers_full"] == 2
    assert oltp_delta["wal_source"] == "backend"
    assert oltp_delta["cluster_wal_bytes"] == 0x100000

    cat_delta = compute_catalog_pg_delta(before, after, backend_wal_totals=backend_totals)
    assert cat_delta["wal_bytes"] == 120_000
    assert cat_delta["wal_source"] == "backend"
    assert cat_delta["cluster_wal_bytes"] == 0x100000

    # Fallback when pg_stat_get_backend_wal is unavailable
    fallback_oltp = compute_pg_delta(before, after, backend_wal_totals={})
    assert fallback_oltp["wal_bytes"] == 0x100000
    assert fallback_oltp["wal_source"] == "cluster_lsn"
    assert fallback_oltp["wal_fpi"] is None
    assert fallback_oltp["cluster_wal_bytes"] == 0x100000

    fallback_cat = compute_catalog_pg_delta(before, after, backend_wal_totals={})
    assert fallback_cat["wal_bytes"] == 0x100000
    assert fallback_cat["wal_source"] == "cluster_lsn"
    assert fallback_cat["wal_fpi"] is None
