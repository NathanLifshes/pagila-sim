"""PostgreSQL 18 DBA telemetry snapshots and delta calculations."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from psycopg import AsyncConnection


def parse_lsn(lsn: str | None) -> int | None:
    """Convert a PostgreSQL WAL LSN string (e.g. '0/1A2B3C40') into an integer byte offset."""
    if not lsn or "/" not in lsn:
        return None
    try:
        hi_hex, lo_hex = lsn.split("/", 1)
        return (int(hi_hex, 16) << 32) + int(lo_hex, 16)
    except ValueError:
        return None


def compute_cache_hit_ratio(blks_hit: int, blks_read: int) -> float | None:
    total = blks_hit + blks_read
    if total <= 0:
        return None
    return round((blks_hit / total) * 100.0, 2)


async def collect_pg_snapshot(conn: AsyncConnection) -> dict[str, Any]:
    """Collect a comprehensive, permission-resilient PostgreSQL 18 telemetry snapshot."""
    from psycopg.rows import dict_row

    snapshot: dict[str, Any] = {
        "captured_at": datetime.now(timezone.utc).isoformat(),
        "database": {},
        "activity": {},
        "wal": {"lsn": None, "lsn_bytes": None},
        "tables": [],
        "payment_partitions": [],
        "pg_stat_statements": {
            "available": False,
            "hint": None,
            "top_queries": [],
        },
    }

    async with conn.cursor(row_factory=dict_row) as cur:
        # 1. Database-level stats
        await cur.execute(
            """
            SELECT
                datname,
                numbackends,
                xact_commit,
                xact_rollback,
                blks_read,
                blks_hit,
                tup_returned,
                tup_fetched,
                tup_inserted,
                tup_updated,
                tup_deleted,
                deadlocks,
                temp_files,
                temp_bytes
            FROM pg_stat_database
            WHERE datname = current_database()
            """
        )
        db_row = await cur.fetchone()
        if db_row:
            db_dict = dict(db_row)
            db_dict["cache_hit_ratio"] = compute_cache_hit_ratio(
                int(db_dict["blks_hit"] or 0),
                int(db_dict["blks_read"] or 0),
            )
            snapshot["database"] = db_dict

        # 2. Session activity & wait states
        await cur.execute(
            """
            SELECT
                COUNT(*) AS total,
                COUNT(*) FILTER (WHERE state = 'active') AS active,
                COUNT(*) FILTER (WHERE state = 'idle') AS idle,
                COUNT(*) FILTER (WHERE state = 'idle in transaction') AS idle_in_tx,
                COUNT(*) FILTER (
                    WHERE state = 'active' AND wait_event_type IS NOT NULL
                ) AS waiting,
                COUNT(*) FILTER (
                    WHERE state = 'active' AND wait_event_type = 'Lock'
                ) AS lock_waiting,
                COUNT(*) FILTER (
                    WHERE application_name = 'pagila-sim:worker'
                ) AS sim_workers,
                COUNT(*) FILTER (
                    WHERE application_name = 'pagila-sim:catalog'
                ) AS catalog_workers
            FROM pg_stat_activity
            WHERE datname = current_database()
              AND pid <> pg_backend_pid()
            """
        )
        act_row = await cur.fetchone()
        if act_row:
            snapshot["activity"] = {k: int(v or 0) for k, v in act_row.items()}

        # 3. WAL LSN (works for superuser / pg_monitor; graceful fallback otherwise)
        try:
            await cur.execute(
                """
                SELECT CASE
                    WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn()::text
                    ELSE pg_current_wal_lsn()::text
                END AS lsn
                """
            )
            wal_row = await cur.fetchone()
            if wal_row and wal_row["lsn"]:
                lsn_str = str(wal_row["lsn"])
                snapshot["wal"] = {
                    "lsn": lsn_str,
                    "lsn_bytes": parse_lsn(lsn_str),
                }
        except Exception as exc:
            await conn.rollback()
            snapshot["wal"]["error"] = str(exc).splitlines()[0]

        # 4. Core Pagila table stats (aggregating payment partitions cleanly)
        await cur.execute(
            """
            WITH grouped AS (
                SELECT
                    CASE
                        WHEN relname LIKE 'payment%' THEN 'payment (all partitions)'
                        ELSE relname
                    END AS table_group,
                    seq_scan,
                    idx_scan,
                    n_tup_ins,
                    n_tup_upd,
                    n_tup_del,
                    n_tup_hot_upd,
                    n_live_tup,
                    n_dead_tup,
                    autovacuum_count,
                    autoanalyze_count
                FROM pg_stat_user_tables
                WHERE schemaname = 'public'
                  AND (
                      relname IN (
                          'film', 'actor', 'film_actor', 'film_category',
                          'inventory', 'customer', 'rental'
                      )
                      OR relname LIKE 'payment%'
                  )
            )
            SELECT
                table_group AS table_name,
                SUM(seq_scan)::bigint AS seq_scan,
                SUM(idx_scan)::bigint AS idx_scan,
                SUM(n_tup_ins)::bigint AS n_tup_ins,
                SUM(n_tup_upd)::bigint AS n_tup_upd,
                SUM(n_tup_del)::bigint AS n_tup_del,
                SUM(n_tup_hot_upd)::bigint AS n_tup_hot_upd,
                SUM(n_live_tup)::bigint AS n_live_tup,
                SUM(n_dead_tup)::bigint AS n_dead_tup,
                SUM(autovacuum_count)::bigint AS autovacuum_count,
                SUM(autoanalyze_count)::bigint AS autoanalyze_count
            FROM grouped
            GROUP BY table_group
            ORDER BY table_group
            """
        )
        snapshot["tables"] = [dict(r) for r in await cur.fetchall()]

        # 5. Payment partitions (diagnostic visibility without auto-DDL)
        await cur.execute(
            """
            SELECT
                child.relname AS partition_name,
                pg_get_expr(child.relpartbound, child.oid) AS bound_expr,
                pg_size_pretty(pg_total_relation_size(child.oid)) AS total_size
            FROM pg_inherits inh
            JOIN pg_class parent ON parent.oid = inh.inhparent
            JOIN pg_namespace pn ON pn.oid = parent.relnamespace
            JOIN pg_class child ON child.oid = inh.inhrelid
            WHERE pn.nspname = 'public'
              AND parent.relname = 'payment'
            ORDER BY child.relname
            """
        )
        snapshot["payment_partitions"] = [dict(r) for r in await cur.fetchall()]

        # 6. pg_stat_statements (optional; gracefully skipped if not enabled)
        try:
            await cur.execute(
                "SELECT 1 FROM pg_extension WHERE extname = 'pg_stat_statements'"
            )
            ext_exists = await cur.fetchone()
            if not ext_exists:
                snapshot["pg_stat_statements"]["hint"] = (
                    "Extension pg_stat_statements is not installed. Enable "
                    "shared_preload_libraries='pg_stat_statements' and run "
                    "CREATE EXTENSION pg_stat_statements; to see top SQL queries."
                )
            else:
                await cur.execute(
                    """
                    SELECT
                        queryid::text AS queryid,
                        calls,
                        round(total_exec_time::numeric, 2)::double precision AS total_exec_ms,
                        round(mean_exec_time::numeric, 3)::double precision AS mean_exec_ms,
                        rows,
                        shared_blks_hit,
                        shared_blks_read,
                        left(regexp_replace(query, E'[\\n\\r\\t]+', ' ', 'g'), 140) AS query
                    FROM pg_stat_statements
                    WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
                      AND query NOT ILIKE '%pg_stat_%'
                      AND query NOT ILIKE '%workload_sim%'
                    ORDER BY total_exec_time DESC
                    LIMIT 8
                    """
                )
                rows = await cur.fetchall()
                snapshot["pg_stat_statements"] = {
                    "available": True,
                    "hint": None,
                    "top_queries": [dict(r) for r in rows],
                }
        except Exception as exc:
            await conn.rollback()
            snapshot["pg_stat_statements"] = {
                "available": False,
                "hint": f"pg_stat_statements unavailable: {str(exc).splitlines()[0]}",
                "top_queries": [],
            }

    return snapshot


def compute_pg_delta(
    before: dict[str, Any] | None,
    after: dict[str, Any] | None,
) -> dict[str, Any]:
    """Compute deltas between two PostgreSQL telemetry snapshots (run before vs after)."""
    if not before or not after:
        return {}

    db_b = before.get("database") or {}
    db_a = after.get("database") or {}

    def _diff(key: str) -> int:
        return max(0, int(db_a.get(key) or 0) - int(db_b.get(key) or 0))

    blks_hit = _diff("blks_hit")
    blks_read = _diff("blks_read")

    lsn_b = (before.get("wal") or {}).get("lsn_bytes")
    lsn_a = (after.get("wal") or {}).get("lsn_bytes")
    wal_bytes = (
        max(0, int(lsn_a) - int(lsn_b))
        if lsn_b is not None and lsn_a is not None
        else None
    )

    tables_b = {t["table_name"]: t for t in before.get("tables") or []}
    table_deltas = []
    for t_after in after.get("tables") or []:
        name = t_after["table_name"]
        t_before = tables_b.get(name, {})
        table_deltas.append(
            {
                "table_name": name,
                "seq_scan": max(0, int(t_after["seq_scan"]) - int(t_before.get("seq_scan", 0))),
                "idx_scan": max(0, int(t_after["idx_scan"]) - int(t_before.get("idx_scan", 0))),
                "n_tup_ins": max(0, int(t_after["n_tup_ins"]) - int(t_before.get("n_tup_ins", 0))),
                "n_tup_upd": max(0, int(t_after["n_tup_upd"]) - int(t_before.get("n_tup_upd", 0))),
                "n_tup_hot_upd": max(
                    0, int(t_after["n_tup_hot_upd"]) - int(t_before.get("n_tup_hot_upd", 0))
                ),
                "n_tup_del": max(0, int(t_after["n_tup_del"]) - int(t_before.get("n_tup_del", 0))),
                "n_live_tup": int(t_after["n_live_tup"]),
                "n_dead_tup": int(t_after["n_dead_tup"]),
                "autovacuum_count": max(
                    0,
                    int(t_after["autovacuum_count"]) - int(t_before.get("autovacuum_count", 0)),
                ),
            }
        )

    return {
        "xact_commit": _diff("xact_commit"),
        "xact_rollback": _diff("xact_rollback"),
        "blks_hit": blks_hit,
        "blks_read": blks_read,
        "cache_hit_ratio": compute_cache_hit_ratio(blks_hit, blks_read),
        "tup_inserted": _diff("tup_inserted"),
        "tup_updated": _diff("tup_updated"),
        "tup_deleted": _diff("tup_deleted"),
        "deadlocks": _diff("deadlocks"),
        "temp_files": _diff("temp_files"),
        "temp_bytes": _diff("temp_bytes"),
        "wal_bytes": wal_bytes,
        "tables": table_deltas,
    }


async def collect_catalog_pg_snapshot(conn: AsyncConnection) -> dict[str, Any]:
    """Collect a Catalog ETL-focused PostgreSQL 18 telemetry snapshot."""
    from psycopg.rows import dict_row

    snapshot: dict[str, Any] = {
        "captured_at": datetime.now(timezone.utc).isoformat(),
        "database": {},
        "activity": {},
        "wal": {"lsn": None, "lsn_bytes": None},
        "tables": [],
        "pg_stat_statements": {
            "available": False,
            "hint": None,
            "top_queries": [],
        },
    }

    async with conn.cursor(row_factory=dict_row) as cur:
        # 1. Database-level stats
        await cur.execute(
            """
            SELECT
                datname,
                numbackends,
                xact_commit,
                xact_rollback,
                blks_read,
                blks_hit,
                tup_inserted,
                tup_updated,
                tup_deleted,
                deadlocks
            FROM pg_stat_database
            WHERE datname = current_database()
            """
        )
        db_row = await cur.fetchone()
        if db_row:
            db_dict = dict(db_row)
            db_dict["cache_hit_ratio"] = compute_cache_hit_ratio(
                int(db_dict["blks_hit"] or 0),
                int(db_dict["blks_read"] or 0),
            )
            snapshot["database"] = db_dict

        # 2. Session activity (catalog workers highlighted)
        await cur.execute(
            """
            SELECT
                COUNT(*) AS total,
                COUNT(*) FILTER (WHERE state = 'active') AS active,
                COUNT(*) FILTER (WHERE state = 'idle') AS idle,
                COUNT(*) FILTER (
                    WHERE state = 'active' AND wait_event_type IS NOT NULL
                ) AS waiting,
                COUNT(*) FILTER (
                    WHERE state = 'active' AND wait_event_type = 'Lock'
                ) AS lock_waiting,
                COUNT(*) FILTER (
                    WHERE application_name = 'pagila-sim:catalog'
                ) AS catalog_workers,
                COUNT(*) FILTER (
                    WHERE application_name = 'pagila-sim:worker'
                ) AS sim_workers
            FROM pg_stat_activity
            WHERE datname = current_database()
              AND pid <> pg_backend_pid()
            """
        )
        act_row = await cur.fetchone()
        if act_row:
            snapshot["activity"] = {k: int(v or 0) for k, v in act_row.items()}

        # 3. WAL LSN
        try:
            await cur.execute(
                """
                SELECT CASE
                    WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn()::text
                    ELSE pg_current_wal_lsn()::text
                END AS lsn
                """
            )
            wal_row = await cur.fetchone()
            if wal_row and wal_row["lsn"]:
                lsn_str = str(wal_row["lsn"])
                snapshot["wal"] = {
                    "lsn": lsn_str,
                    "lsn_bytes": parse_lsn(lsn_str),
                }
        except Exception as exc:
            await conn.rollback()
            snapshot["wal"]["error"] = str(exc).splitlines()[0]

        # 4. Catalog & staging table stats (including physical sizes)
        await cur.execute(
            """
            SELECT
                CASE
                    WHEN schemaname = 'workload_sim' THEN schemaname || '.' || relname
                    ELSE relname
                END AS table_name,
                seq_scan,
                idx_scan,
                n_tup_ins,
                n_tup_upd,
                n_tup_del,
                n_live_tup,
                n_dead_tup,
                autovacuum_count,
                pg_size_pretty(pg_total_relation_size(relid)) AS table_size
            FROM pg_stat_user_tables
            WHERE (
                schemaname = 'public'
                AND relname IN ('film', 'actor', 'film_actor', 'film_category', 'inventory')
            )
            OR (
                schemaname = 'workload_sim'
                AND relname = 'catalog_staging'
            )
            ORDER BY
                CASE WHEN schemaname = 'workload_sim' THEN 0 ELSE 1 END,
                relname
            """
        )
        snapshot["tables"] = [dict(r) for r in await cur.fetchall()]

        # 5. Catalog-specific pg_stat_statements
        try:
            await cur.execute(
                "SELECT 1 FROM pg_extension WHERE extname = 'pg_stat_statements'"
            )
            ext_exists = await cur.fetchone()
            if not ext_exists:
                snapshot["pg_stat_statements"]["hint"] = (
                    "Extension pg_stat_statements is not installed. Enable "
                    "shared_preload_libraries='pg_stat_statements' and run "
                    "CREATE EXTENSION pg_stat_statements; to see catalog SQL queries."
                )
            else:
                await cur.execute(
                    """
                    SELECT
                        queryid::text AS queryid,
                        calls,
                        round(total_exec_time::numeric, 2)::double precision AS total_exec_ms,
                        round(mean_exec_time::numeric, 3)::double precision AS mean_exec_ms,
                        rows,
                        shared_blks_hit,
                        shared_blks_read,
                        left(regexp_replace(query, E'[\\n\\r\\t]+', ' ', 'g'), 140) AS query
                    FROM pg_stat_statements
                    WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
                      AND query NOT ILIKE '%pg_stat_%'
                      AND query NOT ILIKE '%pg_inherits%'
                      AND (
                          query ILIKE '%film%'
                          OR query ILIKE '%actor%'
                          OR query ILIKE '%inventory%'
                          OR query ILIKE '%catalog_staging%'
                      )
                    ORDER BY total_exec_time DESC
                    LIMIT 8
                    """
                )
                rows = await cur.fetchall()
                snapshot["pg_stat_statements"] = {
                    "available": True,
                    "hint": None,
                    "top_queries": [dict(r) for r in rows],
                }
        except Exception as exc:
            await conn.rollback()
            snapshot["pg_stat_statements"] = {
                "available": False,
                "hint": f"pg_stat_statements unavailable: {str(exc).splitlines()[0]}",
                "top_queries": [],
            }

    return snapshot


def compute_catalog_pg_delta(
    before: dict[str, Any] | None,
    after: dict[str, Any] | None,
) -> dict[str, Any]:
    """Compute deltas between two Catalog ETL telemetry snapshots."""
    if not before or not after:
        return {}

    db_b = before.get("database") or {}
    db_a = after.get("database") or {}

    def _diff(key: str) -> int:
        return max(0, int(db_a.get(key) or 0) - int(db_b.get(key) or 0))

    blks_hit = _diff("blks_hit")
    blks_read = _diff("blks_read")

    lsn_b = (before.get("wal") or {}).get("lsn_bytes")
    lsn_a = (after.get("wal") or {}).get("lsn_bytes")
    wal_bytes = (
        max(0, int(lsn_a) - int(lsn_b))
        if lsn_b is not None and lsn_a is not None
        else None
    )

    tables_b = {t["table_name"]: t for t in before.get("tables") or []}
    table_deltas = []
    for t_after in after.get("tables") or []:
        name = t_after["table_name"]
        t_before = tables_b.get(name, {})
        table_deltas.append(
            {
                "table_name": name,
                "seq_scan": max(0, int(t_after["seq_scan"]) - int(t_before.get("seq_scan", 0))),
                "idx_scan": max(0, int(t_after["idx_scan"]) - int(t_before.get("idx_scan", 0))),
                "n_tup_ins": max(0, int(t_after["n_tup_ins"]) - int(t_before.get("n_tup_ins", 0))),
                "n_tup_upd": max(0, int(t_after["n_tup_upd"]) - int(t_before.get("n_tup_upd", 0))),
                "n_tup_del": max(0, int(t_after["n_tup_del"]) - int(t_before.get("n_tup_del", 0))),
                "n_live_tup": int(t_after["n_live_tup"]),
                "n_dead_tup": int(t_after["n_dead_tup"]),
                "autovacuum_count": max(
                    0,
                    int(t_after["autovacuum_count"]) - int(t_before.get("autovacuum_count", 0)),
                ),
                "table_size": t_after.get("table_size") or "-",
            }
        )

    return {
        "xact_commit": _diff("xact_commit"),
        "blks_hit": blks_hit,
        "blks_read": blks_read,
        "cache_hit_ratio": compute_cache_hit_ratio(blks_hit, blks_read),
        "tup_inserted": _diff("tup_inserted"),
        "tup_updated": _diff("tup_updated"),
        "wal_bytes": wal_bytes,
        "tables": table_deltas,
    }
