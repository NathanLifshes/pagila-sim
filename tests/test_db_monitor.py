"""Unit and API tests for PostgreSQL 18 deep DBA monitoring and read-only pg_settings."""

from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

from fastapi.testclient import TestClient

from pagila_sim.config import Settings
from pagila_sim.telemetry import (
    BackendIoTracker,
    classify_pg_settings,
    compute_dead_tuple_pct,
    compute_xid_wraparound_pct,
    format_pg_setting_value,
)
from pagila_sim.web.app import create_app


def _io_snap(backends: list[dict], *, available: bool = True) -> dict:
    return {"available": available, "backends": backends}


def test_backend_io_tracker_seed_deltas_and_pool_churn() -> None:
    tracker = BackendIoTracker()
    tracker.seed(
        _io_snap(
            [
                {
                    "pid": 10,
                    "stats_reset": "r1",
                    "reads": 100,
                    "read_bytes": 819_200,
                    "writes": 50,
                    "write_bytes": 409_600,
                    "extends": 5,
                    "extend_bytes": 40_960,
                    "hits": 2_000,
                    "evictions": 10,
                    "fsyncs": 1,
                    "read_time_ms": 12.5,
                    "write_time_ms": 4.2,
                }
            ]
        )
    )
    assert tracker.totals()["read_bytes"] == 0
    assert tracker.totals()["io_source"] == "backend"

    # Tick 1: PID 10 advances, PID 11 spawns fresh
    tick1 = tracker.update(
        _io_snap(
            [
                {
                    "pid": 10,
                    "stats_reset": "r1",
                    "reads": 120,
                    "read_bytes": 983_040,
                    "writes": 70,
                    "write_bytes": 573_440,
                    "extends": 7,
                    "extend_bytes": 57_344,
                    "hits": 2_500,
                    "evictions": 14,
                    "fsyncs": 1,
                    "read_time_ms": 15.0,
                    "write_time_ms": 6.2,
                },
                {
                    "pid": 11,
                    "stats_reset": "r2",
                    "reads": 10,
                    "read_bytes": 81_920,
                    "writes": 2,
                    "write_bytes": 16_384,
                    "extends": 0,
                    "extend_bytes": 0,
                    "hits": 300,
                    "evictions": 2,
                    "fsyncs": 0,
                    "read_time_ms": 1.1,
                    "write_time_ms": 0.4,
                },
            ]
        )
    )
    assert tick1["reads"] == 30
    assert tick1["read_bytes"] == 245_760
    assert tick1["writes"] == 22
    assert tick1["evictions"] == 6
    assert tick1["read_time_ms"] == 3.6

    # Tick 2: PID 11 closes (vanishes), PID 10 reused with new stats_reset
    tick2 = tracker.update(
        _io_snap(
            [
                {
                    "pid": 10,
                    "stats_reset": "r1-new",
                    "reads": 5,
                    "read_bytes": 40_960,
                    "writes": 3,
                    "write_bytes": 24_576,
                    "extends": 1,
                    "extend_bytes": 8_192,
                    "hits": 50,
                    "evictions": 1,
                    "fsyncs": 0,
                    "read_time_ms": 0.5,
                    "write_time_ms": 0.3,
                }
            ]
        )
    )
    assert tick2["reads"] == 5
    assert tracker.totals()["reads"] == 35
    assert tracker.totals()["read_bytes"] == 286_720
    assert tracker.totals()["evictions"] == 7


def test_concurrent_backend_io_trackers_isolate_workloads() -> None:
    oltp = BackendIoTracker()
    cat = BackendIoTracker()

    oltp.seed(_io_snap([{"pid": 1, "stats_reset": "o", "reads": 10, "read_bytes": 1000, "writes": 0, "write_bytes": 0, "extends": 0, "extend_bytes": 0, "hits": 0, "evictions": 0, "fsyncs": 0, "read_time_ms": 0, "write_time_ms": 0}]))
    cat.seed(_io_snap([{"pid": 2, "stats_reset": "c", "reads": 20, "read_bytes": 2000, "writes": 0, "write_bytes": 0, "extends": 0, "extend_bytes": 0, "hits": 0, "evictions": 0, "fsyncs": 0, "read_time_ms": 0, "write_time_ms": 0}]))

    oltp.update(_io_snap([{"pid": 1, "stats_reset": "o", "reads": 15, "read_bytes": 1500, "writes": 4, "write_bytes": 400, "extends": 0, "extend_bytes": 0, "hits": 100, "evictions": 2, "fsyncs": 0, "read_time_ms": 1.0, "write_time_ms": 0.5}]))
    cat.update(_io_snap([{"pid": 2, "stats_reset": "c", "reads": 50, "read_bytes": 9000, "writes": 30, "write_bytes": 6000, "extends": 10, "extend_bytes": 81920, "hits": 400, "evictions": 9, "fsyncs": 0, "read_time_ms": 5.0, "write_time_ms": 3.0}]))

    assert oltp.totals()["read_bytes"] == 500
    assert oltp.totals()["write_bytes"] == 400
    assert cat.totals()["read_bytes"] == 7000
    assert cat.totals()["write_bytes"] == 6000
    assert cat.totals()["extends"] == 10


def test_format_pg_setting_value_and_strict_modified_flag() -> None:
    assert format_pg_setting_value("16384", "8kB") == "128 MB"
    assert format_pg_setting_value("4096", "kB") == "4 MB"
    assert format_pg_setting_value("1024", "MB") == "1 GB"
    assert format_pg_setting_value("300", "s") == "5 min"
    assert format_pg_setting_value("0", "ms") == "0 ms"
    assert format_pg_setting_value("", "") == "(empty)"
    assert format_pg_setting_value("-1", "8kB") == "-1 (8kB)"

    result = classify_pg_settings(
        [
            {
                "name": "shared_buffers",
                "setting": "32768",
                "boot_val": "16384",
                "unit": "8kB",
                "source": "configuration file",
                "sourcefile": "/var/lib/postgresql/18/docker/postgresql.auto.conf",
                "context": "postmaster",
            },
            {
                "name": "max_wal_size",
                "setting": "1024",
                "boot_val": "1024",
                "unit": "MB",
                "source": "configuration file",
                "sourcefile": "/var/lib/postgresql/18/docker/postgresql.conf",
                "context": "sighup",
            },
            {
                "name": "wal_buffers",
                "setting": "512",
                "boot_val": "-1",
                "unit": "8kB",
                "source": "default",
                "sourcefile": None,
                "context": "postmaster",
            },
            {
                "name": "shared_preload_libraries",
                "setting": "pg_stat_statements",
                "boot_val": "",
                "unit": "",
                "source": "command line",
                "sourcefile": None,
                "context": "postmaster",
            },
            {
                "name": "track_io_timing",
                "setting": "on",
                "boot_val": "off",
                "unit": "",
                "source": "configuration file",
                "sourcefile": "/var/lib/postgresql/18/docker/postgresql.auto.conf",
                "context": "superuser",
            },
            {
                "name": "ignored_unlisted_var",
                "setting": "foo",
                "boot_val": "bar",
                "unit": "",
                "source": "default",
                "sourcefile": None,
                "context": "user",
            },
        ]
    )

    by_name = {s["name"]: s for s in result["settings"]}
    assert "ignored_unlisted_var" not in by_name
    assert result["total_count"] == 5
    # Only shared_buffers, shared_preload_libraries, and track_io_timing actually differ from boot_val
    assert result["modified_count"] == 3
    assert by_name["shared_buffers"]["modified"] is True
    assert by_name["shared_buffers"]["display_value"] == "256 MB"
    assert by_name["shared_buffers"]["display_boot_val"] == "128 MB"
    assert by_name["shared_buffers"]["source_display"] == "postgresql.auto.conf"
    # initdb entry matching boot_val must NOT be flagged MODIFIED
    assert by_name["max_wal_size"]["modified"] is False
    assert by_name["max_wal_size"]["source_display"] == "postgresql.conf"
    # auto-tuned default with boot_val='-1' must NOT be flagged MODIFIED
    assert by_name["wal_buffers"]["modified"] is False
    assert by_name["shared_preload_libraries"]["modified"] is True
    assert by_name["shared_preload_libraries"]["display_boot_val"] == "(empty)"
    assert by_name["track_io_timing"]["modified"] is True


def test_xid_and_dead_tuple_math() -> None:
    assert compute_xid_wraparound_pct(None) is None
    assert compute_xid_wraparound_pct(20_000_000) == 1.0
    assert compute_xid_wraparound_pct(2_500_000_000) == 100.0
    assert compute_dead_tuple_pct(0, 0) == 0.0
    assert compute_dead_tuple_pct(800, 200) == 20.0


def test_routes_and_db_monitor_settings_endpoints() -> None:
    profiles_dir = Path(__file__).resolve().parent.parent / "profiles"
    settings = Settings(SIM_PROFILES_DIR=profiles_dir)

    mock_conn = AsyncMock()
    mock_cm = AsyncMock()
    mock_cm.__aenter__.return_value = mock_conn
    mock_cm.__aexit__.return_value = False

    mock_pools = MagicMock()
    mock_pools._opened = True
    mock_pools.check_connection = AsyncMock(side_effect=RuntimeError("mock offline"))
    mock_pools.telemetry_pool.connection.return_value = mock_cm

    fake_monitor = {"sessions_summary": {"active": 3, "waiting": 1, "blocked": 0}}
    fake_settings = {
        "available": True,
        "read_only": True,
        "categories": ["Memory"],
        "total_count": 1,
        "modified_count": 1,
        "settings": [{"name": "shared_buffers", "modified": True}],
    }

    app = create_app(settings=settings, pools=mock_pools)
    with TestClient(app) as client:
        for path in ("/", "/catalog", "/history"):
            res = client.get(path)
            assert res.status_code == 200
            assert "History &amp; Compare" in res.text
            assert res.headers.get("cache-control") == "no-cache"

        res_js = client.get("/static/app.js")
        assert res_js.status_code == 200
        assert res_js.headers.get("cache-control") == "no-cache"

        with patch("pagila_sim.web.app.collect_db_monitor_snapshot", new=AsyncMock(return_value=fake_monitor)):
            res_mon = client.get("/api/db/monitor")
            assert res_mon.status_code == 200
            assert res_mon.json() == {"available": True, "monitor": fake_monitor}

        with patch("pagila_sim.web.app.collect_db_settings", new=AsyncMock(return_value=fake_settings)):
            res_set = client.get("/api/db/settings")
            assert res_set.status_code == 200
            assert res_set.json()["modified_count"] == 1
            assert res_set.json()["read_only"] is True

        # Graceful offline fallback
        with patch("pagila_sim.web.app.collect_db_monitor_snapshot", new=AsyncMock(side_effect=RuntimeError("db down"))):
            res_down = client.get("/api/db/monitor")
            assert res_down.status_code == 200
            assert res_down.json()["available"] is False
            assert res_down.json()["monitor"] is None

        with patch("pagila_sim.web.app.collect_db_settings", new=AsyncMock(side_effect=RuntimeError("db down"))):
            res_sdown = client.get("/api/db/settings")
            assert res_sdown.status_code == 200
            assert res_sdown.json()["available"] is False
            assert res_sdown.json()["read_only"] is True
