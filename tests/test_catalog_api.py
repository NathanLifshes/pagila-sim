"""Tests for Catalog ETL request validation, telemetry deltas, API endpoints, and CLI help commands."""

from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError
from typer.testing import CliRunner

from pagila_sim.cli import app as cli_app
from pagila_sim.config import CatalogImportRequest, Settings
from pagila_sim.schema import compare_catalog_batches
from pagila_sim.telemetry import compute_catalog_pg_delta, parse_lsn
from pagila_sim.web.app import create_app


def test_catalog_import_request_validation() -> None:
    req = CatalogImportRequest(count=100, year_from=2020, year_to=2026)
    assert req.source == "tmdb"
    assert req.auto_load is True

    with pytest.raises(ValidationError):
        CatalogImportRequest(count=10, year_from=2025, year_to=2020)

    with pytest.raises(ValidationError):
        CatalogImportRequest(count=10, year_from=1890, year_to=2020)


def test_catalog_api_status_page_and_missing_tmdb_key() -> None:
    profiles_dir = Path(__file__).resolve().parent.parent / "profiles"
    settings = Settings(SIM_PROFILES_DIR=profiles_dir, TMDB_API_KEY="")

    mock_pools = MagicMock()
    mock_pools._opened = True
    mock_pools.check_connection = AsyncMock(side_effect=RuntimeError("mock offline"))

    app = create_app(settings=settings, pools=mock_pools)
    with TestClient(app) as client:
        res_catalog_page = client.get("/catalog")
        assert res_catalog_page.status_code == 200
        assert "Catalog ETL" in res_catalog_page.text
        assert "etlThroughputChart" in res_catalog_page.text
        assert "etlPgImpactChart" in res_catalog_page.text

        res_status = client.get("/api/status")
        assert res_status.status_code == 200
        body = res_status.json()
        assert body["tmdb_configured"] is False
        assert "catalog_etl" in body
        assert body["catalog_etl"]["status"] == "idle"

        res_cat = client.get("/api/catalog/status")
        assert res_cat.status_code == 200
        etl = res_cat.json()["etl"]
        assert etl["status"] == "idle"
        assert "series" in etl
        assert "wal_bytes_per_sec" in etl
        assert "active_load_workers" in etl
        assert "total_prod_rows" in etl

        res_import = client.post(
            "/api/catalog/import",
            json={"source": "tmdb", "count": 10, "year_from": 2022, "year_to": 2024},
        )
        assert res_import.status_code == 400
        assert "TMDB_API_KEY" in res_import.json()["detail"]


def test_compute_catalog_pg_delta() -> None:
    before = {
        "database": {
            "xact_commit": 50,
            "blks_hit": 400,
            "blks_read": 100,
            "tup_inserted": 0,
            "tup_updated": 0,
        },
        "wal": {"lsn": "0/100000", "lsn_bytes": parse_lsn("0/100000")},
        "tables": [
            {
                "table_name": "film",
                "seq_scan": 1,
                "idx_scan": 10,
                "n_tup_ins": 1000,
                "n_tup_upd": 0,
                "n_tup_del": 0,
                "n_live_tup": 1000,
                "n_dead_tup": 0,
                "autovacuum_count": 0,
                "table_size": "700 kB",
            }
        ],
    }
    after = {
        "database": {
            "xact_commit": 75,
            "blks_hit": 900,
            "blks_read": 100,
            "tup_inserted": 200,
            "tup_updated": 10,
        },
        "wal": {"lsn": "0/180000", "lsn_bytes": parse_lsn("0/180000")},
        "tables": [
            {
                "table_name": "film",
                "seq_scan": 1,
                "idx_scan": 15,
                "n_tup_ins": 1050,
                "n_tup_upd": 0,
                "n_tup_del": 0,
                "n_live_tup": 1050,
                "n_dead_tup": 0,
                "autovacuum_count": 0,
                "table_size": "740 kB",
            }
        ],
    }

    delta = compute_catalog_pg_delta(before, after)
    assert delta["xact_commit"] == 25
    assert delta["blks_hit"] == 500
    assert delta["blks_read"] == 0
    assert delta["cache_hit_ratio"] == 100.0
    assert delta["wal_bytes"] == 0x80000
    assert delta["tables"][0]["n_tup_ins"] == 50
    assert delta["tables"][0]["table_size"] == "740 kB"


async def test_compare_catalog_batches() -> None:
    batch_a = {
        "batch_id": 1,
        "staged_count": 50,
        "loaded_films": 50,
        "loaded_actors": 200,
        "loaded_film_actors": 350,
        "loaded_film_categories": 80,
        "loaded_inventory": 200,
        "stage_seconds": 10.0,
        "load_seconds": 2.0,
        "load_wal_bytes": 500_000,
    }
    batch_b = {
        "batch_id": 2,
        "staged_count": 100,
        "loaded_films": 100,
        "loaded_actors": 300,
        "loaded_film_actors": 700,
        "loaded_film_categories": 160,
        "loaded_inventory": 400,
        "stage_seconds": 10.0,
        "load_seconds": 2.5,
        "load_wal_bytes": 800_000,
    }
    with patch(
        "pagila_sim.schema.get_catalog_batch",
        new=AsyncMock(side_effect=[batch_a, batch_b]),
    ):
        comp = await compare_catalog_batches(MagicMock(), 1, 2)
    assert comp["diff"]["stage_rate_a"] == 5.0
    assert comp["diff"]["stage_rate_b"] == 10.0
    assert comp["diff"]["stage_rate_pct"] == 100.0
    assert comp["diff"]["load_rate_a"] == 25.0
    assert comp["diff"]["load_rate_b"] == 40.0
    assert comp["diff"]["wal_per_film_a"] == 10000.0
    assert comp["diff"]["wal_per_film_b"] == 8000.0
    assert comp["diff"]["wal_per_film_pct"] == -20.0


def test_cli_catalog_help_commands() -> None:
    runner = CliRunner()
    for cmd in ("catalog-import", "catalog-load", "catalog-batches", "delete-batch"):
        res = runner.invoke(cli_app, [cmd, "--help"])
        assert res.exit_code == 0, f"{cmd} --help failed: {res.stdout}"
