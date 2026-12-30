"""Isolated workload_sim schema initialization, run persistence, artifact COPY, and cleanup."""

from __future__ import annotations

import json
from datetime import datetime
from typing import TYPE_CHECKING, Any, Sequence

if TYPE_CHECKING:
    from psycopg import AsyncConnection

SCHEMA_DDL = """
CREATE SCHEMA IF NOT EXISTS workload_sim;

CREATE TABLE IF NOT EXISTS workload_sim.runs (
    run_id              bigserial PRIMARY KEY,
    label               text NOT NULL DEFAULT '',
    profile_name        text NOT NULL,
    mode                text NOT NULL,
    status              text NOT NULL DEFAULT 'running',
    config_json         jsonb NOT NULL,
    started_at          timestamptz NOT NULL DEFAULT clock_timestamp(),
    ended_at            timestamptz,
    duration_seconds    double precision,
    total_ops           bigint NOT NULL DEFAULT 0,
    total_errors        bigint NOT NULL DEFAULT 0,
    avg_tps             double precision,
    p50_ms              double precision,
    p95_ms              double precision,
    p99_ms              double precision,
    pg_before_json      jsonb,
    pg_after_json       jsonb,
    pg_delta_json       jsonb,
    inserted_rentals    bigint NOT NULL DEFAULT 0,
    inserted_payments   bigint NOT NULL DEFAULT 0,
    deleted_at          timestamptz
);

CREATE TABLE IF NOT EXISTS workload_sim.run_operation_stats (
    run_id          bigint NOT NULL REFERENCES workload_sim.runs(run_id) ON DELETE CASCADE,
    operation       text NOT NULL,
    count           bigint NOT NULL DEFAULT 0,
    errors          bigint NOT NULL DEFAULT 0,
    avg_ms          double precision,
    p50_ms          double precision,
    p95_ms          double precision,
    p99_ms          double precision,
    min_ms          double precision,
    max_ms          double precision,
    PRIMARY KEY (run_id, operation)
);

CREATE TABLE IF NOT EXISTS workload_sim.run_rentals (
    run_id          bigint NOT NULL REFERENCES workload_sim.runs(run_id) ON DELETE CASCADE,
    rental_id       integer NOT NULL,
    PRIMARY KEY (run_id, rental_id)
);

CREATE TABLE IF NOT EXISTS workload_sim.run_payments (
    run_id          bigint NOT NULL REFERENCES workload_sim.runs(run_id) ON DELETE CASCADE,
    payment_id      integer NOT NULL,
    payment_date    timestamptz NOT NULL,
    PRIMARY KEY (run_id, payment_id, payment_date)
);

CREATE INDEX IF NOT EXISTS idx_workload_sim_runs_started_at
    ON workload_sim.runs (started_at DESC);

CREATE TABLE IF NOT EXISTS workload_sim.catalog_batches (
    batch_id                bigserial PRIMARY KEY,
    source                  text NOT NULL,
    year_from               integer NOT NULL,
    year_to                 integer NOT NULL,
    requested_count         integer NOT NULL,
    status                  text NOT NULL DEFAULT 'staging',
    staged_count            integer NOT NULL DEFAULT 0,
    loaded_films            integer NOT NULL DEFAULT 0,
    loaded_actors           integer NOT NULL DEFAULT 0,
    loaded_film_actors      integer NOT NULL DEFAULT 0,
    loaded_film_categories  integer NOT NULL DEFAULT 0,
    loaded_inventory        integer NOT NULL DEFAULT 0,
    stage_seconds           double precision,
    load_seconds            double precision,
    load_wal_bytes          bigint,
    load_wal_records        bigint,
    load_wal_fpi            bigint,
    load_wal_buffers_full   bigint,
    cluster_load_wal_bytes  bigint,
    wal_source              text,
    error_message           text,
    started_at              timestamptz NOT NULL DEFAULT clock_timestamp(),
    ended_at                timestamptz,
    deleted_at              timestamptz
);

CREATE TABLE IF NOT EXISTS workload_sim.catalog_staging (
    staging_id          bigserial PRIMARY KEY,
    batch_id            bigint NOT NULL REFERENCES workload_sim.catalog_batches(batch_id) ON DELETE CASCADE,
    external_id         text NOT NULL,
    source              text NOT NULL,
    title               text NOT NULL,
    description         text NOT NULL DEFAULT '',
    release_year        integer NOT NULL,
    runtime_minutes     integer NOT NULL DEFAULT 100,
    mpaa_rating         text NOT NULL DEFAULT 'PG-13',
    original_language   text NOT NULL DEFAULT 'en',
    genres_json         jsonb NOT NULL DEFAULT '[]'::jsonb,
    actors_json         jsonb NOT NULL DEFAULT '[]'::jsonb,
    copies_per_store    integer NOT NULL DEFAULT 2,
    staged_at           timestamptz NOT NULL DEFAULT clock_timestamp(),
    loaded_at           timestamptz,
    loaded_film_id      integer
);

CREATE INDEX IF NOT EXISTS idx_workload_sim_catalog_staging_pending
    ON workload_sim.catalog_staging (batch_id, staging_id)
    WHERE loaded_at IS NULL;

CREATE TABLE IF NOT EXISTS workload_sim.batch_films (
    batch_id    bigint NOT NULL REFERENCES workload_sim.catalog_batches(batch_id) ON DELETE CASCADE,
    film_id     integer NOT NULL,
    PRIMARY KEY (batch_id, film_id)
);

CREATE TABLE IF NOT EXISTS workload_sim.batch_actors (
    batch_id    bigint NOT NULL REFERENCES workload_sim.catalog_batches(batch_id) ON DELETE CASCADE,
    actor_id    integer NOT NULL,
    PRIMARY KEY (batch_id, actor_id)
);

CREATE TABLE IF NOT EXISTS workload_sim.batch_inventory (
    batch_id        bigint NOT NULL REFERENCES workload_sim.catalog_batches(batch_id) ON DELETE CASCADE,
    inventory_id    integer NOT NULL,
    PRIMARY KEY (batch_id, inventory_id)
);

-- Safe idempotent upgrades for existing catalog_batches tables
ALTER TABLE workload_sim.catalog_batches ADD COLUMN IF NOT EXISTS load_wal_records bigint;
ALTER TABLE workload_sim.catalog_batches ADD COLUMN IF NOT EXISTS load_wal_fpi bigint;
ALTER TABLE workload_sim.catalog_batches ADD COLUMN IF NOT EXISTS load_wal_buffers_full bigint;
ALTER TABLE workload_sim.catalog_batches ADD COLUMN IF NOT EXISTS cluster_load_wal_bytes bigint;
ALTER TABLE workload_sim.catalog_batches ADD COLUMN IF NOT EXISTS wal_source text;
"""


async def get_schema_status(conn: AsyncConnection) -> dict[str, bool]:
    """Return initialization status for both core OLTP and catalog ETL tables."""
    async with conn.cursor() as cur:
        await cur.execute(
            """
            SELECT
                to_regclass('workload_sim.runs') IS NOT NULL,
                to_regclass('workload_sim.catalog_batches') IS NOT NULL
                AND EXISTS (
                    SELECT 1
                    FROM information_schema.columns
                    WHERE table_schema = 'workload_sim'
                      AND table_name = 'catalog_batches'
                      AND column_name = 'load_wal_fpi'
                )
            """
        )
        row = await cur.fetchone()
        runs_ready = bool(row and row[0])
        catalog_ready = bool(row and row[1])
        return {
            "runs_ready": runs_ready,
            "catalog_ready": catalog_ready,
            "initialized": runs_ready and catalog_ready,
        }


async def is_schema_initialized(conn: AsyncConnection) -> bool:
    """Return True if workload_sim.runs exists."""
    async with conn.cursor() as cur:
        await cur.execute("SELECT to_regclass('workload_sim.runs') IS NOT NULL")
        row = await cur.fetchone()
        return bool(row and row[0])


async def is_catalog_schema_initialized(conn: AsyncConnection) -> bool:
    """Return True if workload_sim.catalog_batches exists with PG18 WAL columns."""
    async with conn.cursor() as cur:
        await cur.execute(
            """
            SELECT
                to_regclass('workload_sim.catalog_batches') IS NOT NULL
                AND EXISTS (
                    SELECT 1
                    FROM information_schema.columns
                    WHERE table_schema = 'workload_sim'
                      AND table_name = 'catalog_batches'
                      AND column_name = 'load_wal_fpi'
                )
            """
        )
        row = await cur.fetchone()
        return bool(row and row[0])


async def init_schema(conn: AsyncConnection) -> None:
    """Create the isolated workload_sim schema and tables."""
    async with conn.transaction():
        async with conn.cursor() as cur:
            await cur.execute(SCHEMA_DDL)


async def create_run_record(
    conn: AsyncConnection,
    *,
    label: str,
    profile_name: str,
    mode: str,
    config_dict: dict[str, Any],
    pg_before: dict[str, Any] | None,
) -> int:
    """Insert a new running record into workload_sim.runs and return run_id."""
    from psycopg.types.json import Jsonb

    async with conn.transaction():
        async with conn.cursor() as cur:
            await cur.execute(
                """
                INSERT INTO workload_sim.runs (
                    label, profile_name, mode, status, config_json, pg_before_json
                )
                VALUES (%s, %s, %s, 'running', %s, %s)
                RETURNING run_id
                """,
                (
                    label,
                    profile_name,
                    mode,
                    Jsonb(config_dict),
                    Jsonb(pg_before) if pg_before is not None else None,
                ),
            )
            row = await cur.fetchone()
            return int(row[0])


async def flush_run_artifacts(
    conn: AsyncConnection,
    run_id: int,
    rental_ids: Sequence[int],
    payments: Sequence[tuple[int, datetime]],
) -> None:
    """Batch-load inserted rental and payment IDs using COPY so OLTP workers stay untouched."""
    if not rental_ids and not payments:
        return

    async with conn.transaction():
        async with conn.cursor() as cur:
            if rental_ids:
                async with cur.copy(
                    "COPY workload_sim.run_rentals (run_id, rental_id) FROM STDIN"
                ) as copy:
                    for rental_id in rental_ids:
                        await copy.write_row((run_id, rental_id))

            if payments:
                async with cur.copy(
                    "COPY workload_sim.run_payments (run_id, payment_id, payment_date) FROM STDIN"
                ) as copy:
                    for payment_id, payment_date in payments:
                        await copy.write_row((run_id, payment_id, payment_date))


async def finalize_run_record(
    conn: AsyncConnection,
    *,
    run_id: int,
    status: str,
    duration_seconds: float,
    summary: dict[str, Any],
    pg_after: dict[str, Any] | None,
    pg_delta: dict[str, Any] | None,
    inserted_rentals: int,
    inserted_payments: int,
) -> None:
    """Persist final summary metrics, per-operation stats, and Postgres after/delta snapshots."""
    from psycopg.types.json import Jsonb

    overall = summary.get("overall", {})
    operations = summary.get("operations", {})

    async with conn.transaction():
        async with conn.cursor() as cur:
            await cur.execute(
                """
                UPDATE workload_sim.runs
                SET
                    status = %s,
                    ended_at = clock_timestamp(),
                    duration_seconds = %s,
                    total_ops = %s,
                    total_errors = %s,
                    avg_tps = %s,
                    p50_ms = %s,
                    p95_ms = %s,
                    p99_ms = %s,
                    pg_after_json = %s,
                    pg_delta_json = %s,
                    inserted_rentals = %s,
                    inserted_payments = %s
                WHERE run_id = %s
                """,
                (
                    status,
                    round(duration_seconds, 3),
                    int(overall.get("count", 0)),
                    int(overall.get("errors", 0)),
                    overall.get("tps"),
                    overall.get("p50_ms"),
                    overall.get("p95_ms"),
                    overall.get("p99_ms"),
                    Jsonb(pg_after) if pg_after is not None else None,
                    Jsonb(pg_delta) if pg_delta is not None else None,
                    inserted_rentals,
                    inserted_payments,
                    run_id,
                ),
            )

            for op_name, stats in operations.items():
                await cur.execute(
                    """
                    INSERT INTO workload_sim.run_operation_stats (
                        run_id, operation, count, errors,
                        avg_ms, p50_ms, p95_ms, p99_ms, min_ms, max_ms
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (run_id, operation) DO UPDATE SET
                        count = EXCLUDED.count,
                        errors = EXCLUDED.errors,
                        avg_ms = EXCLUDED.avg_ms,
                        p50_ms = EXCLUDED.p50_ms,
                        p95_ms = EXCLUDED.p95_ms,
                        p99_ms = EXCLUDED.p99_ms,
                        min_ms = EXCLUDED.min_ms,
                        max_ms = EXCLUDED.max_ms
                    """,
                    (
                        run_id,
                        op_name,
                        int(stats.get("count", 0)),
                        int(stats.get("errors", 0)),
                        stats.get("avg_ms"),
                        stats.get("p50_ms"),
                        stats.get("p95_ms"),
                        stats.get("p99_ms"),
                        stats.get("min_ms"),
                        stats.get("max_ms"),
                    ),
                )


async def list_runs(conn: AsyncConnection, limit: int = 50) -> list[dict[str, Any]]:
    """List recent runs from workload_sim.runs."""
    from psycopg.rows import dict_row

    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            """
            SELECT
                run_id, label, profile_name, mode, status,
                started_at, ended_at, duration_seconds,
                total_ops, total_errors, avg_tps,
                p50_ms, p95_ms, p99_ms,
                inserted_rentals, inserted_payments, deleted_at,
                pg_delta_json
            FROM workload_sim.runs
            ORDER BY run_id DESC
            LIMIT %s
            """,
            (limit,),
        )
        rows = await cur.fetchall()
        return [_serialize_row(dict(r)) for r in rows]


async def get_run_detail(conn: AsyncConnection, run_id: int) -> dict[str, Any] | None:
    """Return full metadata, per-operation stats, and Postgres snapshots for a run."""
    from psycopg.rows import dict_row

    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT * FROM workload_sim.runs WHERE run_id = %s",
            (run_id,),
        )
        run_row = await cur.fetchone()
        if not run_row:
            return None

        await cur.execute(
            """
            SELECT operation, count, errors, avg_ms, p50_ms, p95_ms, p99_ms, min_ms, max_ms
            FROM workload_sim.run_operation_stats
            WHERE run_id = %s
            ORDER BY operation
            """,
            (run_id,),
        )
        op_rows = await cur.fetchall()

        result = _serialize_row(dict(run_row))
        result["operations"] = [dict(r) for r in op_rows]
        return result


async def delete_run_data(conn: AsyncConnection, run_id: int) -> dict[str, int]:
    """Delete public.payment and public.rental rows created by a specific run.

    Uses (payment_id, payment_date) join so PostgreSQL prunes untouched payment partitions.
    Keeps the run summary row in workload_sim.runs (marked with deleted_at) for historical comparison.
    """
    async with conn.transaction():
        async with conn.cursor() as cur:
            await cur.execute(
                """
                DELETE FROM public.payment p
                USING workload_sim.run_payments rp
                WHERE rp.run_id = %s
                  AND p.payment_id = rp.payment_id
                  AND p.payment_date = rp.payment_date
                """,
                (run_id,),
            )
            deleted_payments = cur.rowcount

            await cur.execute(
                """
                DELETE FROM public.rental r
                USING workload_sim.run_rentals rr
                WHERE rr.run_id = %s
                  AND r.rental_id = rr.rental_id
                """,
                (run_id,),
            )
            deleted_rentals = cur.rowcount

            await cur.execute(
                "DELETE FROM workload_sim.run_payments WHERE run_id = %s",
                (run_id,),
            )
            await cur.execute(
                "DELETE FROM workload_sim.run_rentals WHERE run_id = %s",
                (run_id,),
            )
            await cur.execute(
                """
                UPDATE workload_sim.runs
                SET deleted_at = clock_timestamp()
                WHERE run_id = %s
                """,
                (run_id,),
            )

    return {
        "run_id": run_id,
        "deleted_payments": deleted_payments,
        "deleted_rentals": deleted_rentals,
    }


async def compare_runs(
    conn: AsyncConnection,
    run_id_a: int,
    run_id_b: int,
) -> dict[str, Any]:
    """Build a structured side-by-side comparison between two historical runs."""
    run_a = await get_run_detail(conn, run_id_a)
    run_b = await get_run_detail(conn, run_id_b)
    if not run_a:
        raise ValueError(f"Run {run_id_a} not found.")
    if not run_b:
        raise ValueError(f"Run {run_id_b} not found.")

    def _pct_change(a: float | None, b: float | None) -> float | None:
        if a is None or b is None or a == 0:
            return None
        return round(((b - a) / abs(a)) * 100.0, 2)

    ops_a = {o["operation"]: o for o in run_a["operations"]}
    ops_b = {o["operation"]: o for o in run_b["operations"]}
    all_ops = sorted(set(ops_a) | set(ops_b))

    op_diffs = []
    for op in all_ops:
        oa = ops_a.get(op, {})
        ob = ops_b.get(op, {})
        op_diffs.append(
            {
                "operation": op,
                "count_a": oa.get("count", 0),
                "count_b": ob.get("count", 0),
                "p50_a_ms": oa.get("p50_ms"),
                "p50_b_ms": ob.get("p50_ms"),
                "p50_pct": _pct_change(oa.get("p50_ms"), ob.get("p50_ms")),
                "p95_a_ms": oa.get("p95_ms"),
                "p95_b_ms": ob.get("p95_ms"),
                "p95_pct": _pct_change(oa.get("p95_ms"), ob.get("p95_ms")),
                "p99_a_ms": oa.get("p99_ms"),
                "p99_b_ms": ob.get("p99_ms"),
                "p99_pct": _pct_change(oa.get("p99_ms"), ob.get("p99_ms")),
            }
        )

    delta_a = run_a.get("pg_delta_json") or {}
    delta_b = run_b.get("pg_delta_json") or {}

    return {
        "run_a": run_a,
        "run_b": run_b,
        "summary_diff": {
            "avg_tps_a": run_a.get("avg_tps"),
            "avg_tps_b": run_b.get("avg_tps"),
            "avg_tps_pct": _pct_change(run_a.get("avg_tps"), run_b.get("avg_tps")),
            "p50_a_ms": run_a.get("p50_ms"),
            "p50_b_ms": run_b.get("p50_ms"),
            "p50_pct": _pct_change(run_a.get("p50_ms"), run_b.get("p50_ms")),
            "p95_a_ms": run_a.get("p95_ms"),
            "p95_b_ms": run_b.get("p95_ms"),
            "p95_pct": _pct_change(run_a.get("p95_ms"), run_b.get("p95_ms")),
            "p99_a_ms": run_a.get("p99_ms"),
            "p99_b_ms": run_b.get("p99_ms"),
            "p99_pct": _pct_change(run_a.get("p99_ms"), run_b.get("p99_ms")),
            "wal_bytes_a": delta_a.get("wal_bytes"),
            "wal_bytes_b": delta_b.get("wal_bytes"),
            "wal_bytes_pct": _pct_change(
                delta_a.get("wal_bytes"), delta_b.get("wal_bytes")
            ),
            "wal_records_a": delta_a.get("wal_records"),
            "wal_records_b": delta_b.get("wal_records"),
            "wal_records_pct": _pct_change(
                delta_a.get("wal_records"), delta_b.get("wal_records")
            ),
            "wal_fpi_a": delta_a.get("wal_fpi"),
            "wal_fpi_b": delta_b.get("wal_fpi"),
            "wal_fpi_pct": _pct_change(
                delta_a.get("wal_fpi"), delta_b.get("wal_fpi")
            ),
            "wal_buffers_full_a": delta_a.get("wal_buffers_full"),
            "wal_buffers_full_b": delta_b.get("wal_buffers_full"),
            "wal_buffers_full_pct": _pct_change(
                delta_a.get("wal_buffers_full"), delta_b.get("wal_buffers_full")
            ),
            "cluster_wal_bytes_a": delta_a.get("cluster_wal_bytes"),
            "cluster_wal_bytes_b": delta_b.get("cluster_wal_bytes"),
            "cluster_wal_bytes_pct": _pct_change(
                delta_a.get("cluster_wal_bytes"), delta_b.get("cluster_wal_bytes")
            ),
            "wal_source_a": delta_a.get("wal_source"),
            "wal_source_b": delta_b.get("wal_source"),
            "cache_hit_ratio_a": delta_a.get("cache_hit_ratio"),
            "cache_hit_ratio_b": delta_b.get("cache_hit_ratio"),
            "blks_read_a": delta_a.get("blks_read"),
            "blks_read_b": delta_b.get("blks_read"),
        },
        "operation_diffs": op_diffs,
    }


def _serialize_row(row: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k, v in row.items():
        if isinstance(v, datetime):
            out[k] = v.isoformat()
        elif isinstance(v, str) and k.endswith("_json"):
            try:
                out[k] = json.loads(v)
            except Exception:
                out[k] = v
        else:
            out[k] = v
    return out


async def list_catalog_batches(
    conn: AsyncConnection,
    limit: int = 50,
) -> list[dict[str, Any]]:
    """List recent real-movie import batches from workload_sim.catalog_batches."""
    from psycopg.rows import dict_row

    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            """
            SELECT
                batch_id, source, year_from, year_to, requested_count,
                status, staged_count, loaded_films, loaded_actors,
                loaded_film_actors, loaded_film_categories, loaded_inventory,
                stage_seconds, load_seconds, load_wal_bytes,
                load_wal_records, load_wal_fpi, load_wal_buffers_full,
                cluster_load_wal_bytes, wal_source,
                error_message, started_at, ended_at, deleted_at
            FROM workload_sim.catalog_batches
            ORDER BY batch_id DESC
            LIMIT %s
            """,
            (limit,),
        )
        rows = await cur.fetchall()
        return [_serialize_row(dict(r)) for r in rows]


async def get_catalog_batch(
    conn: AsyncConnection,
    batch_id: int,
) -> dict[str, Any] | None:
    """Return a single catalog batch record from workload_sim.catalog_batches."""
    from psycopg.rows import dict_row

    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            """
            SELECT
                batch_id, source, year_from, year_to, requested_count,
                status, staged_count, loaded_films, loaded_actors,
                loaded_film_actors, loaded_film_categories, loaded_inventory,
                stage_seconds, load_seconds, load_wal_bytes,
                load_wal_records, load_wal_fpi, load_wal_buffers_full,
                cluster_load_wal_bytes, wal_source,
                error_message, started_at, ended_at, deleted_at
            FROM workload_sim.catalog_batches
            WHERE batch_id = %s
            """,
            (batch_id,),
        )
        row = await cur.fetchone()
        return _serialize_row(dict(row)) if row else None


def _enrich_batch_metrics(batch: dict[str, Any]) -> dict[str, Any]:
    staged = int(batch.get("staged_count") or 0)
    films = int(batch.get("loaded_films") or 0)
    actors = int(batch.get("loaded_actors") or 0)
    film_actors = int(batch.get("loaded_film_actors") or 0)
    film_categories = int(batch.get("loaded_film_categories") or 0)
    inventory = int(batch.get("loaded_inventory") or 0)
    stage_s = batch.get("stage_seconds")
    load_s = batch.get("load_seconds")
    wal = batch.get("load_wal_bytes")

    total_prod_rows = films + actors + film_actors + film_categories + inventory
    stage_rate = round(staged / stage_s, 2) if stage_s and stage_s > 0 and staged > 0 else None
    load_rate = round(films / load_s, 2) if load_s and load_s > 0 and films > 0 else None
    wal_per_film = round(wal / films, 1) if wal is not None and films > 0 else None
    return {
        **batch,
        "total_prod_rows": total_prod_rows,
        "stage_rate": stage_rate,
        "load_rate": load_rate,
        "wal_per_film_bytes": wal_per_film,
    }


async def compare_catalog_batches(
    conn: AsyncConnection,
    batch_id_a: int,
    batch_id_b: int,
) -> dict[str, Any]:
    """Build a structured side-by-side comparison between two Catalog ETL batches."""
    raw_a = await get_catalog_batch(conn, batch_id_a)
    raw_b = await get_catalog_batch(conn, batch_id_b)
    if not raw_a:
        raise ValueError(f"Catalog batch {batch_id_a} not found.")
    if not raw_b:
        raise ValueError(f"Catalog batch {batch_id_b} not found.")

    batch_a = _enrich_batch_metrics(raw_a)
    batch_b = _enrich_batch_metrics(raw_b)

    def _pct_change(a: float | int | None, b: float | int | None) -> float | None:
        if a is None or b is None or a == 0:
            return None
        return round(((float(b) - float(a)) / abs(float(a))) * 100.0, 2)

    return {
        "batch_a": batch_a,
        "batch_b": batch_b,
        "diff": {
            "staged_count_a": batch_a["staged_count"],
            "staged_count_b": batch_b["staged_count"],
            "staged_count_pct": _pct_change(batch_a["staged_count"], batch_b["staged_count"]),
            "stage_seconds_a": batch_a["stage_seconds"],
            "stage_seconds_b": batch_b["stage_seconds"],
            "stage_seconds_pct": _pct_change(batch_a["stage_seconds"], batch_b["stage_seconds"]),
            "stage_rate_a": batch_a["stage_rate"],
            "stage_rate_b": batch_b["stage_rate"],
            "stage_rate_pct": _pct_change(batch_a["stage_rate"], batch_b["stage_rate"]),
            "loaded_films_a": batch_a["loaded_films"],
            "loaded_films_b": batch_b["loaded_films"],
            "loaded_films_pct": _pct_change(batch_a["loaded_films"], batch_b["loaded_films"]),
            "load_seconds_a": batch_a["load_seconds"],
            "load_seconds_b": batch_b["load_seconds"],
            "load_seconds_pct": _pct_change(batch_a["load_seconds"], batch_b["load_seconds"]),
            "load_rate_a": batch_a["load_rate"],
            "load_rate_b": batch_b["load_rate"],
            "load_rate_pct": _pct_change(batch_a["load_rate"], batch_b["load_rate"]),
            "total_prod_rows_a": batch_a["total_prod_rows"],
            "total_prod_rows_b": batch_b["total_prod_rows"],
            "total_prod_rows_pct": _pct_change(
                batch_a["total_prod_rows"], batch_b["total_prod_rows"]
            ),
            "load_wal_bytes_a": batch_a["load_wal_bytes"],
            "load_wal_bytes_b": batch_b["load_wal_bytes"],
            "load_wal_bytes_pct": _pct_change(
                batch_a["load_wal_bytes"], batch_b["load_wal_bytes"]
            ),
            "wal_per_film_a": batch_a["wal_per_film_bytes"],
            "wal_per_film_b": batch_b["wal_per_film_bytes"],
            "wal_per_film_pct": _pct_change(
                batch_a["wal_per_film_bytes"], batch_b["wal_per_film_bytes"]
            ),
            "load_wal_records_a": batch_a.get("load_wal_records"),
            "load_wal_records_b": batch_b.get("load_wal_records"),
            "load_wal_records_pct": _pct_change(
                batch_a.get("load_wal_records"), batch_b.get("load_wal_records")
            ),
            "load_wal_fpi_a": batch_a.get("load_wal_fpi"),
            "load_wal_fpi_b": batch_b.get("load_wal_fpi"),
            "load_wal_fpi_pct": _pct_change(
                batch_a.get("load_wal_fpi"), batch_b.get("load_wal_fpi")
            ),
            "load_wal_buffers_full_a": batch_a.get("load_wal_buffers_full"),
            "load_wal_buffers_full_b": batch_b.get("load_wal_buffers_full"),
            "load_wal_buffers_full_pct": _pct_change(
                batch_a.get("load_wal_buffers_full"), batch_b.get("load_wal_buffers_full")
            ),
            "cluster_load_wal_bytes_a": batch_a.get("cluster_load_wal_bytes"),
            "cluster_load_wal_bytes_b": batch_b.get("cluster_load_wal_bytes"),
            "cluster_load_wal_bytes_pct": _pct_change(
                batch_a.get("cluster_load_wal_bytes"), batch_b.get("cluster_load_wal_bytes")
            ),
            "wal_source_a": batch_a.get("wal_source"),
            "wal_source_b": batch_b.get("wal_source"),
        },
    }


async def count_pending_staged(
    conn: AsyncConnection,
    batch_id: int | None = None,
) -> int:
    """Return the count of staged catalog rows waiting to be promoted into public.*."""
    async with conn.cursor() as cur:
        if batch_id is not None:
            await cur.execute(
                """
                SELECT COUNT(*)
                FROM workload_sim.catalog_staging
                WHERE loaded_at IS NULL AND batch_id = %s
                """,
                (batch_id,),
            )
        else:
            await cur.execute(
                "SELECT COUNT(*) FROM workload_sim.catalog_staging WHERE loaded_at IS NULL"
            )
        row = await cur.fetchone()
        return int(row[0] or 0)


async def delete_catalog_batch_data(
    conn: AsyncConnection,
    batch_id: int,
) -> dict[str, int]:
    """Delete all public.* rows created by a catalog batch in FK-safe order.

    Removes payments/rentals tied to the batch's inventory, inventory, film links,
    films, and any batch-created actors no longer referenced by any other film.
    Keeps the summary row in workload_sim.catalog_batches with deleted_at set.
    """
    async with conn.transaction():
        async with conn.cursor() as cur:
            await cur.execute(
                """
                DELETE FROM public.payment p
                USING public.rental r, workload_sim.batch_inventory bi
                WHERE bi.batch_id = %s
                  AND r.inventory_id = bi.inventory_id
                  AND p.rental_id = r.rental_id
                """,
                (batch_id,),
            )
            deleted_payments = cur.rowcount

            await cur.execute(
                """
                DELETE FROM public.rental r
                USING workload_sim.batch_inventory bi
                WHERE bi.batch_id = %s
                  AND r.inventory_id = bi.inventory_id
                """,
                (batch_id,),
            )
            deleted_rentals = cur.rowcount

            await cur.execute(
                """
                DELETE FROM public.inventory i
                USING workload_sim.batch_inventory bi
                WHERE bi.batch_id = %s
                  AND i.inventory_id = bi.inventory_id
                """,
                (batch_id,),
            )
            deleted_inventory = cur.rowcount

            await cur.execute(
                """
                DELETE FROM public.film_actor fa
                USING workload_sim.batch_films bf
                WHERE bf.batch_id = %s
                  AND fa.film_id = bf.film_id
                """,
                (batch_id,),
            )

            await cur.execute(
                """
                DELETE FROM public.film_category fc
                USING workload_sim.batch_films bf
                WHERE bf.batch_id = %s
                  AND fc.film_id = bf.film_id
                """,
                (batch_id,),
            )

            await cur.execute(
                """
                DELETE FROM public.film f
                USING workload_sim.batch_films bf
                WHERE bf.batch_id = %s
                  AND f.film_id = bf.film_id
                """,
                (batch_id,),
            )
            deleted_films = cur.rowcount

            await cur.execute(
                """
                DELETE FROM public.actor a
                USING workload_sim.batch_actors ba
                WHERE ba.batch_id = %s
                  AND a.actor_id = ba.actor_id
                  AND NOT EXISTS (
                      SELECT 1
                      FROM public.film_actor fa
                      WHERE fa.actor_id = a.actor_id
                  )
                """,
                (batch_id,),
            )
            deleted_actors = cur.rowcount

            await cur.execute(
                "DELETE FROM workload_sim.batch_inventory WHERE batch_id = %s",
                (batch_id,),
            )
            await cur.execute(
                "DELETE FROM workload_sim.batch_films WHERE batch_id = %s",
                (batch_id,),
            )
            await cur.execute(
                "DELETE FROM workload_sim.batch_actors WHERE batch_id = %s",
                (batch_id,),
            )
            await cur.execute(
                "DELETE FROM workload_sim.catalog_staging WHERE batch_id = %s",
                (batch_id,),
            )
            await cur.execute(
                """
                UPDATE workload_sim.catalog_batches
                SET deleted_at = clock_timestamp()
                WHERE batch_id = %s
                """,
                (batch_id,),
            )

    return {
        "batch_id": batch_id,
        "deleted_payments": deleted_payments,
        "deleted_rentals": deleted_rentals,
        "deleted_inventory": deleted_inventory,
        "deleted_films": deleted_films,
        "deleted_actors": deleted_actors,
    }
