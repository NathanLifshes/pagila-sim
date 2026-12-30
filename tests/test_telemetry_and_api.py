"""Tests for WAL LSN parsing, Postgres telemetry delta computation, and FastAPI endpoints."""

from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

from fastapi.testclient import TestClient

from pagila_sim.config import Settings
from pagila_sim.telemetry import compute_pg_delta, parse_lsn
from pagila_sim.web.app import create_app


def test_parse_lsn_and_pg_delta() -> None:
    assert parse_lsn("0/1000") == 4096
    assert parse_lsn("1/0") == 0x100000000
    assert parse_lsn("invalid") is None

    before = {
        "database": {
            "xact_commit": 100,
            "xact_rollback": 2,
            "blks_hit": 900,
            "blks_read": 100,
            "tup_inserted": 50,
            "tup_updated": 10,
            "tup_deleted": 0,
            "deadlocks": 0,
            "temp_files": 0,
            "temp_bytes": 0,
        },
        "wal": {"lsn": "0/100000", "lsn_bytes": parse_lsn("0/100000")},
        "tables": [
            {
                "table_name": "rental",
                "seq_scan": 1,
                "idx_scan": 50,
                "n_tup_ins": 10,
                "n_tup_upd": 5,
                "n_tup_hot_upd": 2,
                "n_tup_del": 0,
                "n_live_tup": 16044,
                "n_dead_tup": 5,
                "autovacuum_count": 0,
            }
        ],
    }
    after = {
        "database": {
            "xact_commit": 350,
            "xact_rollback": 4,
            "blks_hit": 1850,
            "blks_read": 150,
            "tup_inserted": 250,
            "tup_updated": 90,
            "tup_deleted": 0,
            "deadlocks": 0,
            "temp_files": 1,
            "temp_bytes": 8192,
        },
        "wal": {"lsn": "0/200000", "lsn_bytes": parse_lsn("0/200000")},
        "tables": [
            {
                "table_name": "rental",
                "seq_scan": 1,
                "idx_scan": 250,
                "n_tup_ins": 110,
                "n_tup_upd": 45,
                "n_tup_hot_upd": 12,
                "n_tup_del": 0,
                "n_live_tup": 16144,
                "n_dead_tup": 45,
                "autovacuum_count": 1,
            }
        ],
    }

    delta = compute_pg_delta(before, after)
    assert delta["xact_commit"] == 250
    assert delta["xact_rollback"] == 2
    assert delta["blks_hit"] == 950
    assert delta["blks_read"] == 50
    assert delta["cache_hit_ratio"] == 95.0
    assert delta["wal_bytes"] == 0x100000
    assert delta["tables"][0]["n_tup_ins"] == 100
    assert delta["tables"][0]["autovacuum_count"] == 1


def test_web_ui_index_and_status_with_mock_pools() -> None:
    profiles_dir = Path(__file__).resolve().parent.parent / "profiles"
    settings = Settings(SIM_PROFILES_DIR=profiles_dir)

    mock_pools = MagicMock()
    mock_pools._opened = True
    mock_pools.check_connection = AsyncMock(side_effect=RuntimeError("mock offline"))

    app = create_app(settings=settings, pools=mock_pools)
    with TestClient(app) as client:
        res_home = client.get("/")
        assert res_home.status_code == 200
        assert "Pagila Workload Simulator" in res_home.text

        res_status = client.get("/api/status")
        assert res_status.status_code == 200
        payload = res_status.json()
        assert payload["db_connected"] is False
        assert len(payload["profiles"]) >= 3
        assert payload["engine"]["status"] == "idle"
