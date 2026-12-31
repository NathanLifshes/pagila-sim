"""PostgreSQL 18 DBA telemetry snapshots and delta calculations."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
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


class BackendWalTracker:
    """Tracks monotonic per-backend WAL deltas keyed by (pid, stats_reset).

    Uses PostgreSQL 18's pg_stat_get_backend_wal(pid) snapshots so closed,
    recycled, or stats-reset pool connections never produce negative or
    undercounted WAL totals.
    """

    def __init__(self) -> None:
        self.available: bool = False
        self.wal_bytes: int = 0
        self.wal_records: int = 0
        self.wal_fpi: int = 0
        self.wal_buffers_full: int = 0
        self._last_seen: dict[tuple[int, str], tuple[int, int, int, int]] = {}

    def reset(self) -> None:
        self.available = False
        self.wal_bytes = 0
        self.wal_records = 0
        self.wal_fpi = 0
        self.wal_buffers_full = 0
        self._last_seen.clear()

    def seed(self, backend_wal: dict[str, Any] | None) -> None:
        """Seed baseline counters from warm pool connections without counting old WAL."""
        self.reset()
        if not backend_wal or not backend_wal.get("available"):
            return
        self.available = True
        for row in backend_wal.get("backends") or []:
            key = (int(row["pid"]), str(row.get("stats_reset") or ""))
            self._last_seen[key] = (
                int(row.get("wal_bytes") or 0),
                int(row.get("wal_records") or 0),
                int(row.get("wal_fpi") or 0),
                int(row.get("wal_buffers_full") or 0),
            )

    def update(self, backend_wal: dict[str, Any] | None) -> dict[str, int]:
        """Accumulate monotonic deltas since the previous snapshot and return this tick's delta."""
        tick_bytes = 0
        tick_records = 0
        tick_fpi = 0
        tick_buf_full = 0

        if not backend_wal or not backend_wal.get("available"):
            return {
                "wal_bytes": 0,
                "wal_records": 0,
                "wal_fpi": 0,
                "wal_buffers_full": 0,
            }

        self.available = True
        for row in backend_wal.get("backends") or []:
            key = (int(row["pid"]), str(row.get("stats_reset") or ""))
            cur = (
                int(row.get("wal_bytes") or 0),
                int(row.get("wal_records") or 0),
                int(row.get("wal_fpi") or 0),
                int(row.get("wal_buffers_full") or 0),
            )
            if key in self._last_seen:
                prev = self._last_seen[key]
                d_bytes = max(0, cur[0] - prev[0])
                d_records = max(0, cur[1] - prev[1])
                d_fpi = max(0, cur[2] - prev[2])
                d_buf_full = max(0, cur[3] - prev[3])
            else:
                # Brand-new PID (pool scale-up) or recycled PID with a new stats_reset
                d_bytes = max(0, cur[0])
                d_records = max(0, cur[1])
                d_fpi = max(0, cur[2])
                d_buf_full = max(0, cur[3])

            self._last_seen[key] = cur
            tick_bytes += d_bytes
            tick_records += d_records
            tick_fpi += d_fpi
            tick_buf_full += d_buf_full

        self.wal_bytes += tick_bytes
        self.wal_records += tick_records
        self.wal_fpi += tick_fpi
        self.wal_buffers_full += tick_buf_full
        return {
            "wal_bytes": tick_bytes,
            "wal_records": tick_records,
            "wal_fpi": tick_fpi,
            "wal_buffers_full": tick_buf_full,
        }

    def totals(self) -> dict[str, Any]:
        """Return isolated cumulative totals when backend WAL tracking is available."""
        if not self.available:
            return {}
        return {
            "wal_bytes": self.wal_bytes,
            "wal_records": self.wal_records,
            "wal_fpi": self.wal_fpi,
            "wal_buffers_full": self.wal_buffers_full,
            "wal_source": "backend",
        }


async def collect_backend_wal(
    conn: AsyncConnection,
    application_name: str,
) -> dict[str, Any]:
    """Query PostgreSQL 18 per-backend WAL stats for a specific application_name."""
    from psycopg.rows import dict_row

    try:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT
                    a.pid,
                    w.wal_records::bigint      AS wal_records,
                    w.wal_fpi::bigint          AS wal_fpi,
                    w.wal_bytes::bigint        AS wal_bytes,
                    w.wal_buffers_full::bigint AS wal_buffers_full,
                    w.stats_reset::text        AS stats_reset
                FROM pg_stat_activity a
                CROSS JOIN LATERAL pg_stat_get_backend_wal(a.pid) w
                WHERE a.datname = current_database()
                  AND a.application_name = %s
                """,
                (application_name,),
            )
            rows = await cur.fetchall()
            return {
                "available": True,
                "application_name": application_name,
                "backends": [dict(r) for r in rows],
            }
    except Exception as exc:
        await conn.rollback()
        return {
            "available": False,
            "application_name": application_name,
            "backends": [],
            "error": str(exc).splitlines()[0],
        }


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

    # 7. PostgreSQL 18 isolated per-backend WAL for OLTP workers
    snapshot["backend_wal"] = await collect_backend_wal(conn, "pagila-sim:worker")

    return snapshot


def compute_pg_delta(
    before: dict[str, Any] | None,
    after: dict[str, Any] | None,
    *,
    backend_wal_totals: dict[str, Any] | None = None,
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
    cluster_wal_bytes = (
        max(0, int(lsn_a) - int(lsn_b))
        if lsn_b is not None and lsn_a is not None
        else None
    )

    if backend_wal_totals and backend_wal_totals.get("wal_source") == "backend":
        wal_bytes = int(backend_wal_totals.get("wal_bytes") or 0)
        wal_records = int(backend_wal_totals.get("wal_records") or 0)
        wal_fpi = int(backend_wal_totals.get("wal_fpi") or 0)
        wal_buffers_full = int(backend_wal_totals.get("wal_buffers_full") or 0)
        wal_source = "backend"
    else:
        wal_bytes = cluster_wal_bytes
        wal_records = None
        wal_fpi = None
        wal_buffers_full = None
        wal_source = "cluster_lsn"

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
        "wal_records": wal_records,
        "wal_fpi": wal_fpi,
        "wal_buffers_full": wal_buffers_full,
        "cluster_wal_bytes": cluster_wal_bytes,
        "wal_source": wal_source,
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

    # 6. PostgreSQL 18 isolated per-backend WAL for Catalog ETL workers
    snapshot["backend_wal"] = await collect_backend_wal(conn, "pagila-sim:catalog")

    return snapshot


def compute_catalog_pg_delta(
    before: dict[str, Any] | None,
    after: dict[str, Any] | None,
    *,
    backend_wal_totals: dict[str, Any] | None = None,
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
    cluster_wal_bytes = (
        max(0, int(lsn_a) - int(lsn_b))
        if lsn_b is not None and lsn_a is not None
        else None
    )

    if backend_wal_totals and backend_wal_totals.get("wal_source") == "backend":
        wal_bytes = int(backend_wal_totals.get("wal_bytes") or 0)
        wal_records = int(backend_wal_totals.get("wal_records") or 0)
        wal_fpi = int(backend_wal_totals.get("wal_fpi") or 0)
        wal_buffers_full = int(backend_wal_totals.get("wal_buffers_full") or 0)
        wal_source = "backend"
    else:
        wal_bytes = cluster_wal_bytes
        wal_records = None
        wal_fpi = None
        wal_buffers_full = None
        wal_source = "cluster_lsn"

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
        "wal_records": wal_records,
        "wal_fpi": wal_fpi,
        "wal_buffers_full": wal_buffers_full,
        "cluster_wal_bytes": cluster_wal_bytes,
        "wal_source": wal_source,
        "tables": table_deltas,
    }


# ---------------------------------------------------------------------------
# PostgreSQL 18 Deep DBA Monitoring (Waits, Blocks, I/O, Memory, Vacuum, GUCs)
# ---------------------------------------------------------------------------


def compute_xid_wraparound_pct(xid_age: int | None) -> float | None:
    """Compute database XID age as a percentage of PostgreSQL's 2B wraparound limit."""
    if xid_age is None:
        return None
    return round(min(100.0, max(0.0, (int(xid_age) / 2_000_000_000) * 100.0)), 4)


def compute_dead_tuple_pct(live: int, dead: int) -> float:
    """Compute dead-tuple percentage for a table."""
    total = max(0, int(live)) + max(0, int(dead))
    if total <= 0:
        return 0.0
    return round((max(0, int(dead)) / total) * 100.0, 2)


def _format_byte_amount(num_bytes: float) -> str:
    if num_bytes == 0:
        return "0 B"
    abs_val = abs(num_bytes)
    for unit, scale in (("GB", 1024**3), ("MB", 1024**2), ("kB", 1024)):
        if abs_val >= scale and (abs_val % scale == 0 or abs_val >= scale * 10):
            scaled = num_bytes / scale
            return f"{int(scaled)} {unit}" if scaled == int(scaled) else f"{scaled:.1f} {unit}"
        if abs_val >= scale:
            scaled = num_bytes / scale
            return f"{int(scaled)} {unit}" if scaled == int(scaled) else f"{scaled:.1f} {unit}"
    return f"{int(num_bytes)} B"


def format_pg_setting_value(raw: str | None, unit: str | None) -> str:
    """Format a raw pg_settings value + unit into a human-readable string."""
    if raw is None or str(raw) == "":
        return "(empty)"
    val_str = str(raw)
    unit_str = str(unit or "").strip()
    if not unit_str:
        return val_str

    try:
        num = float(val_str)
    except ValueError:
        return f"{val_str} {unit_str}"

    if num == -1:
        return f"-1 ({unit_str})"

    if unit_str in ("8kB", "16kB", "kB", "MB", "GB"):
        mult = {
            "8kB": 8 * 1024,
            "16kB": 16 * 1024,
            "kB": 1024,
            "MB": 1024**2,
            "GB": 1024**3,
        }[unit_str]
        return _format_byte_amount(num * mult)

    if unit_str == "ms":
        if num >= 60_000 and num % 60_000 == 0:
            return f"{int(num // 60_000)} min"
        if num >= 1000 and num % 1000 == 0:
            return f"{int(num // 1000)} s"
        return f"{int(num) if num.is_integer() else num} ms"

    if unit_str == "s":
        if num >= 3600 and num % 3600 == 0:
            return f"{int(num // 3600)} h"
        if num >= 60 and num % 60 == 0:
            return f"{int(num // 60)} min"
        return f"{int(num) if num.is_integer() else num} s"

    if unit_str == "min":
        if num >= 60 and num % 60 == 0:
            return f"{int(num // 60)} h"
        return f"{int(num) if num.is_integer() else num} min"

    return f"{val_str} {unit_str}"


class BackendIoTracker:
    """Tracks monotonic per-backend I/O deltas keyed by (pid, stats_reset).

    Uses PostgreSQL 18's pg_stat_get_backend_io(pid) snapshots so closed,
    recycled, or stats-reset pool connections never undercount I/O totals.
    """

    _INT_FIELDS = (
        "reads",
        "read_bytes",
        "writes",
        "write_bytes",
        "extends",
        "extend_bytes",
        "hits",
        "evictions",
        "fsyncs",
    )
    _FLOAT_FIELDS = ("read_time_ms", "write_time_ms")

    def __init__(self) -> None:
        self.available: bool = False
        self.reads: int = 0
        self.read_bytes: int = 0
        self.writes: int = 0
        self.write_bytes: int = 0
        self.extends: int = 0
        self.extend_bytes: int = 0
        self.hits: int = 0
        self.evictions: int = 0
        self.fsyncs: int = 0
        self.read_time_ms: float = 0.0
        self.write_time_ms: float = 0.0
        self._last_seen: dict[tuple[int, str], tuple[float, ...]] = {}

    def reset(self) -> None:
        self.available = False
        for field in self._INT_FIELDS:
            setattr(self, field, 0)
        for field in self._FLOAT_FIELDS:
            setattr(self, field, 0.0)
        self._last_seen.clear()

    @staticmethod
    def _extract_tuple(row: dict[str, Any]) -> tuple[float, ...]:
        return (
            int(row.get("reads") or 0),
            int(row.get("read_bytes") or 0),
            int(row.get("writes") or 0),
            int(row.get("write_bytes") or 0),
            int(row.get("extends") or 0),
            int(row.get("extend_bytes") or 0),
            int(row.get("hits") or 0),
            int(row.get("evictions") or 0),
            int(row.get("fsyncs") or 0),
            float(row.get("read_time_ms") or row.get("read_time") or 0.0),
            float(row.get("write_time_ms") or row.get("write_time") or 0.0),
        )

    def seed(self, backend_io: dict[str, Any] | None) -> None:
        """Seed baseline counters from warm pool connections without counting old I/O."""
        self.reset()
        if not backend_io or not backend_io.get("available"):
            return
        self.available = True
        for row in backend_io.get("backends") or []:
            key = (int(row["pid"]), str(row.get("stats_reset") or ""))
            self._last_seen[key] = self._extract_tuple(row)

    def update(self, backend_io: dict[str, Any] | None) -> dict[str, int | float]:
        """Accumulate monotonic deltas since the previous snapshot and return this tick's delta."""
        all_fields = self._INT_FIELDS + self._FLOAT_FIELDS
        deltas: list[float] = [0.0] * len(all_fields)

        if not backend_io or not backend_io.get("available"):
            return {
                f: (0 if f in self._INT_FIELDS else 0.0) for f in all_fields
            }

        self.available = True
        for row in backend_io.get("backends") or []:
            key = (int(row["pid"]), str(row.get("stats_reset") or ""))
            cur = self._extract_tuple(row)
            prev = self._last_seen.get(key)
            for idx, cur_val in enumerate(cur):
                if prev is not None:
                    d_val = max(0.0, cur_val - prev[idx])
                else:
                    d_val = max(0.0, cur_val)
                deltas[idx] += d_val
            self._last_seen[key] = cur

        result: dict[str, int | float] = {}
        for idx, field in enumerate(self._INT_FIELDS):
            d_int = int(deltas[idx])
            setattr(self, field, getattr(self, field) + d_int)
            result[field] = d_int
        for offset, field in enumerate(self._FLOAT_FIELDS, start=len(self._INT_FIELDS)):
            d_flt = round(float(deltas[offset]), 3)
            setattr(self, field, round(getattr(self, field) + d_flt, 3))
            result[field] = d_flt
        return result

    def totals(self) -> dict[str, Any]:
        """Return isolated cumulative totals when backend I/O tracking is available."""
        if not self.available:
            return {}
        return {
            "reads": self.reads,
            "read_bytes": self.read_bytes,
            "writes": self.writes,
            "write_bytes": self.write_bytes,
            "extends": self.extends,
            "extend_bytes": self.extend_bytes,
            "hits": self.hits,
            "evictions": self.evictions,
            "fsyncs": self.fsyncs,
            "read_time_ms": round(self.read_time_ms, 2),
            "write_time_ms": round(self.write_time_ms, 2),
            "io_source": "backend",
        }


async def collect_backend_io(
    conn: AsyncConnection,
    application_name: str,
) -> dict[str, Any]:
    """Query PostgreSQL 18 per-backend I/O stats for a specific application_name."""
    from psycopg.rows import dict_row

    try:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT
                    a.pid,
                    COALESCE(SUM(io.reads), 0)::bigint                  AS reads,
                    COALESCE(SUM(io.read_bytes), 0)::bigint             AS read_bytes,
                    COALESCE(SUM(io.writes), 0)::bigint                 AS writes,
                    COALESCE(SUM(io.write_bytes), 0)::bigint            AS write_bytes,
                    COALESCE(SUM(io.extends), 0)::bigint                AS extends,
                    COALESCE(SUM(io.extend_bytes), 0)::bigint           AS extend_bytes,
                    COALESCE(SUM(io.hits), 0)::bigint                   AS hits,
                    COALESCE(SUM(io.evictions), 0)::bigint              AS evictions,
                    COALESCE(SUM(io.fsyncs), 0)::bigint                 AS fsyncs,
                    round(COALESCE(SUM(io.read_time), 0)::numeric, 2)::double precision  AS read_time_ms,
                    round(COALESCE(SUM(io.write_time), 0)::numeric, 2)::double precision AS write_time_ms,
                    COALESCE(MAX(io.stats_reset)::text, '')             AS stats_reset
                FROM pg_stat_activity a
                CROSS JOIN LATERAL pg_stat_get_backend_io(a.pid) io
                WHERE a.datname = current_database()
                  AND a.application_name = %s
                GROUP BY a.pid
                """,
                (application_name,),
            )
            rows = await cur.fetchall()
            return {
                "available": True,
                "application_name": application_name,
                "backends": [dict(r) for r in rows],
            }
    except Exception as exc:
        await conn.rollback()
        return {
            "available": False,
            "application_name": application_name,
            "backends": [],
            "error": str(exc).splitlines()[0],
        }


SETTINGS_CATEGORIES = (
    "Memory",
    "WAL & Checkpoints",
    "I/O & PG 18 AIO",
    "Connections",
    "Autovacuum",
)

CURATED_PG_SETTINGS: dict[str, tuple[str, str]] = {
    # Memory
    "shared_buffers": (
        "Memory",
        "Main RAM buffer pool. Typical starting point is ~25% of host RAM.",
    ),
    "work_mem": (
        "Memory",
        "Per sort/hash node per backend. Raise if temp_files / temp_bytes spike.",
    ),
    "maintenance_work_mem": (
        "Memory",
        "Memory used by CREATE INDEX, VACUUM, and autovacuum workers.",
    ),
    "effective_cache_size": (
        "Memory",
        "Planner hint for shared_buffers + OS page cache (does not allocate RAM).",
    ),
    "temp_buffers": (
        "Memory",
        "Session-local memory for temporary tables and staging operations.",
    ),
    "hash_mem_multiplier": (
        "Memory",
        "Multiplier applied to work_mem for hash-based operations.",
    ),
    # WAL & Checkpoints
    "wal_level": (
        "WAL & Checkpoints",
        "Controls WAL detail (minimal, replica, or logical replication).",
    ),
    "wal_buffers": (
        "WAL & Checkpoints",
        "Watch wal_buffers_full; raise toward 16 MB if WAL buffers fill frequently.",
    ),
    "max_wal_size": (
        "WAL & Checkpoints",
        "Frequent num_requested checkpoints during heavy loads mean raise this.",
    ),
    "min_wal_size": (
        "WAL & Checkpoints",
        "Minimum WAL retained across checkpoints for segment reuse.",
    ),
    "checkpoint_timeout": (
        "WAL & Checkpoints",
        "Maximum interval between automatic timed checkpoints.",
    ),
    "checkpoint_completion_target": (
        "WAL & Checkpoints",
        "Spreads checkpoint writes across this fraction of checkpoint_timeout.",
    ),
    "full_page_writes": (
        "WAL & Checkpoints",
        "Prevents torn pages; drives wal_fpi spikes right after checkpoints.",
    ),
    "synchronous_commit": (
        "WAL & Checkpoints",
        "Controls whether commits wait for WAL flush (off/local only for non-critical tests).",
    ),
    "wal_compression": (
        "WAL & Checkpoints",
        "Compresses full-page images (FPI) in WAL to reduce bytes written.",
    ),
    # I/O & PG 18 AIO
    "io_method": (
        "I/O & PG 18 AIO",
        "PG 18 Async I/O backend: worker, io_uring (Linux), or sync.",
    ),
    "io_workers": (
        "I/O & PG 18 AIO",
        "PG 18 AIO worker pool size when io_method = worker.",
    ),
    "track_io_timing": (
        "I/O & PG 18 AIO",
        "Required for non-zero read_time/write_time in pg_stat_io and backend_io.",
    ),
    "effective_io_concurrency": (
        "I/O & PG 18 AIO",
        "Concurrent async reads issued on SSD/NVMe storage.",
    ),
    "random_page_cost": (
        "I/O & PG 18 AIO",
        "Planner cost for random disk reads (lower to ~1.1 on fast SSDs).",
    ),
    "bgwriter_lru_maxpages": (
        "I/O & PG 18 AIO",
        "Raise if maxwritten_clean climbs in pg_stat_bgwriter.",
    ),
    "bgwriter_delay": (
        "I/O & PG 18 AIO",
        "Sleep time between background writer cleaning rounds.",
    ),
    # Connections
    "max_connections": (
        "Connections",
        "Keep modest and use pooling (pagila-sim separates OLTP and Catalog pools).",
    ),
    "idle_in_transaction_session_timeout": (
        "Connections",
        "0 means unlimited — forgotten idle-in-tx sessions hold locks and block vacuum.",
    ),
    "lock_timeout": (
        "Connections",
        "Fail fast instead of queuing blocked sessions behind DDL or row locks.",
    ),
    "statement_timeout": (
        "Connections",
        "Hard upper bound on single statement runtime (0 disables).",
    ),
    "shared_preload_libraries": (
        "Connections",
        "Server-startup libraries (e.g. pg_stat_statements for SQL digest tracking).",
    ),
    # Autovacuum
    "autovacuum": (
        "Autovacuum",
        "Keep ON to reclaim dead tuples and prevent XID wraparound.",
    ),
    "autovacuum_max_workers": (
        "Autovacuum",
        "Maximum concurrent autovacuum workers across tables.",
    ),
    "autovacuum_vacuum_scale_factor": (
        "Autovacuum",
        "Triggers at this fraction of dead tuples + threshold; lower for hot OLTP tables.",
    ),
    "autovacuum_analyze_scale_factor": (
        "Autovacuum",
        "Fraction of changed tuples before auto-ANALYZE refreshes planner stats.",
    ),
    "autovacuum_naptime": (
        "Autovacuum",
        "Delay between autovacuum launcher checks per database.",
    ),
    "autovacuum_vacuum_cost_limit": (
        "Autovacuum",
        "Higher values let autovacuum finish faster on busy write tables.",
    ),
}


def classify_pg_settings(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """Normalize, categorize, and flag MODIFIED (setting != boot_val) PostgreSQL settings."""
    items: list[dict[str, Any]] = []
    category_order = {cat: idx for idx, cat in enumerate(SETTINGS_CATEGORIES)}

    for row in rows:
        name = str(row.get("name") or "")
        if not name or name not in CURATED_PG_SETTINGS:
            continue
        category, hint = CURATED_PG_SETTINGS[name]
        raw_setting = "" if row.get("setting") is None else str(row["setting"])
        raw_boot = "" if row.get("boot_val") is None else str(row["boot_val"])
        unit = row.get("unit")
        source = str(row.get("source") or "default")
        sourcefile = row.get("sourcefile")
        context = str(row.get("context") or "")

        # Strict MODIFIED rule: actual active value differs from compiled boot_val
        # (ignoring auto-tuned GUCs whose boot_val is '-1' while source is still 'default')
        modified = (raw_setting != raw_boot) and not (
            source == "default" and raw_boot == "-1"
        )
        source_display = Path(str(sourcefile)).name if sourcefile else source

        items.append(
            {
                "name": name,
                "category": category,
                "setting": raw_setting,
                "boot_val": raw_boot,
                "unit": str(unit or ""),
                "display_value": format_pg_setting_value(raw_setting, unit),
                "display_boot_val": format_pg_setting_value(raw_boot, unit),
                "source": source,
                "source_display": source_display,
                "context": context,
                "modified": modified,
                "hint": hint,
            }
        )

    items.sort(key=lambda s: (category_order.get(s["category"], 99), s["name"]))
    modified_count = sum(1 for s in items if s["modified"])
    return {
        "available": True,
        "read_only": True,
        "categories": list(SETTINGS_CATEGORIES),
        "total_count": len(items),
        "modified_count": modified_count,
        "settings": items,
    }


async def collect_db_settings(conn: AsyncConnection) -> dict[str, Any]:
    """Read-only snapshot of curated PostgreSQL 18 configuration variables."""
    from psycopg.rows import dict_row

    names = list(CURATED_PG_SETTINGS.keys())
    try:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT
                    name,
                    setting,
                    unit,
                    boot_val,
                    source,
                    sourcefile,
                    context
                FROM pg_settings
                WHERE name = ANY(%s)
                ORDER BY name
                """,
                (names,),
            )
            rows = [dict(r) for r in await cur.fetchall()]
        return classify_pg_settings(rows)
    except Exception as exc:
        await conn.rollback()
        return {
            "available": False,
            "read_only": True,
            "categories": list(SETTINGS_CATEGORIES),
            "total_count": 0,
            "modified_count": 0,
            "settings": [],
            "error": str(exc).splitlines()[0],
        }


async def collect_db_monitor_snapshot(conn: AsyncConnection) -> dict[str, Any]:
    """Collect deep PostgreSQL 18 DBA monitoring telemetry (permission-resilient)."""
    from psycopg.rows import dict_row

    snapshot: dict[str, Any] = {
        "captured_at": datetime.now(timezone.utc).isoformat(),
        "sessions_summary": {
            "total": 0,
            "active": 0,
            "idle": 0,
            "idle_in_tx": 0,
            "waiting": 0,
            "blocked": 0,
            "lock_waiting": 0,
            "sim_workers": 0,
            "catalog_workers": 0,
            "max_connections": 0,
        },
        "wait_events": [],
        "blocking_chains": [],
        "locks": [],
        "sessions": [],
        "pg_stat_io": {
            "available": False,
            "rows": [],
            "totals": {
                "read_bytes": 0,
                "write_bytes": 0,
                "extend_bytes": 0,
                "hits": 0,
                "evictions": 0,
                "fsyncs": 0,
            },
        },
        "checkpointer": {"available": False},
        "bgwriter": {"available": False},
        "memory": {
            "temp_files": 0,
            "temp_bytes": 0,
            "blks_hit": 0,
            "blks_read": 0,
            "cache_hit_ratio": None,
            "deadlocks": 0,
            "wal_buffers_full": 0,
        },
        "buffercache": {
            "available": False,
            "hint": None,
            "used_pct": None,
            "dirty_pct": None,
            "total_mb": None,
            "top_relations": [],
        },
        "vacuum_tx": {
            "active_vacuums": [],
            "oldest_open_tx_s": 0.0,
            "oldest_idle_in_tx_s": 0.0,
            "xid_age": None,
            "xid_wraparound_pct": None,
            "dead_tables": [],
        },
        "storage": {
            "database_size_bytes": 0,
            "database_size_pretty": "-",
            "top_tables": [],
            "wal_dir": {
                "available": False,
                "hint": None,
                "file_count": 0,
                "total_bytes": 0,
                "total_pretty": "-",
            },
        },
        "backend_io_oltp": {"available": False, "application_name": "pagila-sim:worker", "backends": []},
        "backend_io_catalog": {"available": False, "application_name": "pagila-sim:catalog", "backends": []},
    }

    async with conn.cursor(row_factory=dict_row) as cur:
        # 1. Sessions summary + max_connections
        try:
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
                        WHERE cardinality(pg_blocking_pids(pid)) > 0
                    ) AS blocked,
                    COUNT(*) FILTER (
                        WHERE state = 'active' AND wait_event_type = 'Lock'
                    ) AS lock_waiting,
                    COUNT(*) FILTER (
                        WHERE application_name = 'pagila-sim:worker'
                    ) AS sim_workers,
                    COUNT(*) FILTER (
                        WHERE application_name = 'pagila-sim:catalog'
                    ) AS catalog_workers,
                    current_setting('max_connections')::int AS max_connections
                FROM pg_stat_activity
                WHERE datname = current_database()
                  AND pid <> pg_backend_pid()
                """
            )
            row = await cur.fetchone()
            if row:
                snapshot["sessions_summary"] = {k: int(v or 0) for k, v in row.items()}
        except Exception:
            await conn.rollback()

        # 2. Wait events breakdown
        try:
            await cur.execute(
                """
                SELECT
                    COALESCE(wait_event_type, 'CPU') AS wait_event_type,
                    COALESCE(wait_event, 'Running') AS wait_event,
                    COUNT(*)::int AS count
                FROM pg_stat_activity
                WHERE datname = current_database()
                  AND pid <> pg_backend_pid()
                  AND state = 'active'
                GROUP BY 1, 2
                ORDER BY count DESC, wait_event_type, wait_event
                LIMIT 12
                """
            )
            snapshot["wait_events"] = [dict(r) for r in await cur.fetchall()]
        except Exception:
            await conn.rollback()

        # 3. Blocking chains via pg_blocking_pids
        try:
            await cur.execute(
                """
                WITH blocked AS (
                    SELECT
                        v.pid AS blocked_pid,
                        v.application_name AS blocked_app,
                        COALESCE(v.wait_event_type || ':' || v.wait_event, 'Lock') AS blocked_wait,
                        round(COALESCE(EXTRACT(EPOCH FROM (clock_timestamp() - v.query_start)), 0)::numeric, 2)::double precision AS blocked_age_s,
                        left(regexp_replace(COALESCE(v.query, ''), E'[\\n\\r\\t]+', ' ', 'g'), 140) AS blocked_query,
                        unnest(pg_blocking_pids(v.pid)) AS blocker_pid
                    FROM pg_stat_activity v
                    WHERE v.datname = current_database()
                      AND cardinality(pg_blocking_pids(v.pid)) > 0
                )
                SELECT
                    b.blocker_pid,
                    COALESCE(blk.application_name, '') AS blocker_app,
                    COALESCE(blk.state, 'unknown') AS blocker_state,
                    round(COALESCE(EXTRACT(EPOCH FROM (clock_timestamp() - COALESCE(blk.xact_start, blk.query_start))), 0)::numeric, 2)::double precision AS blocker_age_s,
                    left(regexp_replace(COALESCE(blk.query, ''), E'[\\n\\r\\t]+', ' ', 'g'), 140) AS blocker_query,
                    array_agg(b.blocked_pid ORDER BY b.blocked_pid) AS victim_pids,
                    MAX(b.blocked_wait) AS victim_wait,
                    MAX(b.blocked_query) AS victim_query
                FROM blocked b
                LEFT JOIN pg_stat_activity blk ON blk.pid = b.blocker_pid
                GROUP BY b.blocker_pid, blk.application_name, blk.state, blk.xact_start, blk.query_start, blk.query
                ORDER BY COUNT(*) DESC, blocker_age_s DESC
                LIMIT 10
                """
            )
            snapshot["blocking_chains"] = [dict(r) for r in await cur.fetchall()]
        except Exception:
            await conn.rollback()

        # 4. Lock mode summary (pg_locks)
        try:
            await cur.execute(
                """
                SELECT
                    l.mode,
                    COUNT(*) FILTER (WHERE l.granted)::int AS granted_count,
                    COUNT(*) FILTER (WHERE NOT l.granted)::int AS waiting_count,
                    string_agg(DISTINCT COALESCE(c.relname, l.locktype), ', ') AS relations
                FROM pg_locks l
                LEFT JOIN pg_class c ON c.oid = l.relation
                WHERE l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
                   OR l.database IS NULL
                GROUP BY l.mode
                ORDER BY waiting_count DESC, granted_count DESC
                LIMIT 12
                """
            )
            rows = []
            for r in await cur.fetchall():
                item = dict(r)
                rels = str(item.get("relations") or "")
                item["relations"] = rels[:80] + ("..." if len(rels) > 80 else "")
                rows.append(item)
            snapshot["locks"] = rows
        except Exception:
            await conn.rollback()

        # 5. Live sessions list (top 25)
        try:
            await cur.execute(
                """
                SELECT
                    pid,
                    COALESCE(application_name, '') AS application_name,
                    COALESCE(usename, '') AS usename,
                    COALESCE(state, 'unknown') AS state,
                    COALESCE(wait_event_type, '') AS wait_event_type,
                    COALESCE(wait_event, '') AS wait_event,
                    COALESCE(pg_blocking_pids(pid), ARRAY[]::int[]) AS blocking_pids,
                    round(COALESCE(EXTRACT(EPOCH FROM (clock_timestamp() - xact_start)), 0)::numeric, 2)::double precision AS tx_age_s,
                    round(COALESCE(EXTRACT(EPOCH FROM (clock_timestamp() - query_start)), 0)::numeric, 2)::double precision AS query_age_s,
                    left(regexp_replace(COALESCE(query, ''), E'[\\n\\r\\t]+', ' ', 'g'), 140) AS query
                FROM pg_stat_activity
                WHERE datname = current_database()
                  AND pid <> pg_backend_pid()
                ORDER BY
                    CASE
                        WHEN cardinality(pg_blocking_pids(pid)) > 0 THEN 0
                        WHEN state = 'idle in transaction' THEN 1
                        WHEN state = 'active' THEN 2
                        ELSE 3
                    END,
                    tx_age_s DESC,
                    pid ASC
                LIMIT 25
                """
            )
            snapshot["sessions"] = [dict(r) for r in await cur.fetchall()]
        except Exception:
            await conn.rollback()

        # 6. Cluster pg_stat_io (PG 18 byte columns — no op_bytes!)
        try:
            await cur.execute(
                """
                SELECT
                    backend_type,
                    object,
                    context,
                    COALESCE(reads, 0)::bigint AS reads,
                    COALESCE(read_bytes, 0)::bigint AS read_bytes,
                    COALESCE(writes, 0)::bigint AS writes,
                    COALESCE(write_bytes, 0)::bigint AS write_bytes,
                    COALESCE(extends, 0)::bigint AS extends,
                    COALESCE(extend_bytes, 0)::bigint AS extend_bytes,
                    COALESCE(hits, 0)::bigint AS hits,
                    COALESCE(evictions, 0)::bigint AS evictions,
                    COALESCE(fsyncs, 0)::bigint AS fsyncs,
                    round(COALESCE(read_time, 0)::numeric, 2)::double precision AS read_time_ms,
                    round(COALESCE(write_time, 0)::numeric, 2)::double precision AS write_time_ms
                FROM pg_stat_io
                WHERE (
                    COALESCE(reads, 0) + COALESCE(writes, 0) + COALESCE(extends, 0)
                    + COALESCE(hits, 0) + COALESCE(evictions, 0) + COALESCE(fsyncs, 0)
                ) > 0
                ORDER BY (COALESCE(read_bytes, 0) + COALESCE(write_bytes, 0)) DESC, hits DESC
                LIMIT 20
                """
            )
            io_rows = [dict(r) for r in await cur.fetchall()]
            totals = {
                "read_bytes": sum(int(r["read_bytes"]) for r in io_rows),
                "write_bytes": sum(int(r["write_bytes"]) for r in io_rows),
                "extend_bytes": sum(int(r["extend_bytes"]) for r in io_rows),
                "hits": sum(int(r["hits"]) for r in io_rows),
                "evictions": sum(int(r["evictions"]) for r in io_rows),
                "fsyncs": sum(int(r["fsyncs"]) for r in io_rows),
            }
            snapshot["pg_stat_io"] = {
                "available": True,
                "rows": io_rows,
                "totals": totals,
            }
        except Exception as exc:
            await conn.rollback()
            snapshot["pg_stat_io"]["error"] = str(exc).splitlines()[0]

        # 7. Checkpointer (PG 17/18 dedicated view)
        try:
            await cur.execute(
                """
                SELECT
                    COALESCE(num_timed, 0)::bigint AS num_timed,
                    COALESCE(num_requested, 0)::bigint AS num_requested,
                    round(COALESCE(write_time, 0)::numeric, 1)::double precision AS write_time_ms,
                    round(COALESCE(sync_time, 0)::numeric, 1)::double precision AS sync_time_ms,
                    COALESCE(buffers_written, 0)::bigint AS buffers_written,
                    COALESCE(slru_written, 0)::bigint AS slru_written
                FROM pg_stat_checkpointer
                """
            )
            row = await cur.fetchone()
            if row:
                cp = dict(row)
                cp["available"] = True
                snapshot["checkpointer"] = cp
        except Exception as exc:
            await conn.rollback()
            snapshot["checkpointer"] = {"available": False, "error": str(exc).splitlines()[0]}

        # 8. BGWriter
        try:
            await cur.execute(
                """
                SELECT
                    COALESCE(buffers_clean, 0)::bigint AS buffers_clean,
                    COALESCE(maxwritten_clean, 0)::bigint AS maxwritten_clean,
                    COALESCE(buffers_alloc, 0)::bigint AS buffers_alloc
                FROM pg_stat_bgwriter
                """
            )
            row = await cur.fetchone()
            if row:
                bg = dict(row)
                bg["available"] = True
                snapshot["bgwriter"] = bg
        except Exception as exc:
            await conn.rollback()
            snapshot["bgwriter"] = {"available": False, "error": str(exc).splitlines()[0]}

        # 9. Memory & temp spills (+ wal_buffers_full from pg_stat_wal)
        try:
            await cur.execute(
                """
                SELECT
                    COALESCE(temp_files, 0)::bigint AS temp_files,
                    COALESCE(temp_bytes, 0)::bigint AS temp_bytes,
                    COALESCE(blks_hit, 0)::bigint AS blks_hit,
                    COALESCE(blks_read, 0)::bigint AS blks_read,
                    COALESCE(deadlocks, 0)::bigint AS deadlocks
                FROM pg_stat_database
                WHERE datname = current_database()
                """
            )
            db_row = await cur.fetchone()
            if db_row:
                mem = dict(db_row)
                mem["cache_hit_ratio"] = compute_cache_hit_ratio(
                    int(mem["blks_hit"]), int(mem["blks_read"])
                )
                mem["wal_buffers_full"] = 0
                snapshot["memory"] = mem
        except Exception:
            await conn.rollback()

        try:
            await cur.execute(
                "SELECT COALESCE(wal_buffers_full, 0)::bigint AS wal_buffers_full FROM pg_stat_wal"
            )
            wal_row = await cur.fetchone()
            if wal_row:
                snapshot["memory"]["wal_buffers_full"] = int(wal_row["wal_buffers_full"] or 0)
        except Exception:
            await conn.rollback()

        # 10. Optional pg_buffercache RAM breakdown
        try:
            await cur.execute("SELECT 1 FROM pg_extension WHERE extname = 'pg_buffercache'")
            if not await cur.fetchone():
                snapshot["buffercache"]["hint"] = (
                    "Extension pg_buffercache is not installed. Run as admin: "
                    "CREATE EXTENSION IF NOT EXISTS pg_buffercache; "
                    "GRANT pg_read_all_stats TO pagila_sim;"
                )
            else:
                await cur.execute(
                    """
                    SELECT
                        COUNT(*)::bigint AS total_buffers,
                        COUNT(*) FILTER (WHERE relfilenode IS NOT NULL)::bigint AS used_buffers,
                        COUNT(*) FILTER (WHERE isdirty)::bigint AS dirty_buffers,
                        current_setting('block_size')::int AS block_size
                    FROM pg_buffercache
                    """
                )
                sum_row = await cur.fetchone()
                if sum_row and int(sum_row["total_buffers"] or 0) > 0:
                    total_b = int(sum_row["total_buffers"])
                    used_b = int(sum_row["used_buffers"] or 0)
                    dirty_b = int(sum_row["dirty_buffers"] or 0)
                    blk_sz = int(sum_row["block_size"] or 8192)
                    await cur.execute(
                        """
                        SELECT
                            n.nspname || '.' || c.relname AS relation_name,
                            round(((COUNT(*)::numeric * current_setting('block_size')::int) / (1024 * 1024)), 2)::double precision AS ram_mb,
                            round((COUNT(*) FILTER (WHERE b.isdirty)::numeric * 100.0) / GREATEST(COUNT(*), 1), 1)::double precision AS dirty_pct
                        FROM pg_buffercache b
                        JOIN pg_class c ON pg_relation_filenode(c.oid) = b.relfilenode
                        JOIN pg_namespace n ON n.oid = c.relnamespace
                        WHERE b.reldatabase IN (
                            0, (SELECT oid FROM pg_database WHERE datname = current_database())
                        )
                          AND n.nspname IN ('public', 'workload_sim')
                        GROUP BY n.nspname, c.relname
                        ORDER BY COUNT(*) DESC
                        LIMIT 8
                        """
                    )
                    top_rels = [dict(r) for r in await cur.fetchall()]
                    snapshot["buffercache"] = {
                        "available": True,
                        "hint": None,
                        "used_pct": round((used_b / total_b) * 100.0, 1),
                        "dirty_pct": round((dirty_b / total_b) * 100.0, 1),
                        "total_mb": round((total_b * blk_sz) / (1024 * 1024), 1),
                        "top_relations": top_rels,
                    }
        except Exception as exc:
            await conn.rollback()
            snapshot["buffercache"] = {
                "available": False,
                "hint": f"pg_buffercache unavailable: {str(exc).splitlines()[0]}",
                "used_pct": None,
                "dirty_pct": None,
                "total_mb": None,
                "top_relations": [],
            }

        # 11. Autovacuum progress, tx ages, XID wraparound, dead tuples
        try:
            await cur.execute(
                """
                SELECT
                    p.pid,
                    COALESCE(n.nspname || '.' || c.relname, p.relid::text) AS relation_name,
                    p.phase,
                    COALESCE(p.heap_blks_total, 0)::bigint AS heap_blks_total,
                    COALESCE(p.heap_blks_scanned, 0)::bigint AS heap_blks_scanned,
                    COALESCE(p.heap_blks_vacuumed, 0)::bigint AS heap_blks_vacuumed,
                    COALESCE(p.index_vacuum_count, 0)::bigint AS index_vacuum_count,
                    CASE
                        WHEN COALESCE(p.heap_blks_total, 0) > 0
                        THEN round((p.heap_blks_scanned::numeric * 100.0) / p.heap_blks_total, 1)::double precision
                        ELSE 0.0
                    END AS progress_pct
                FROM pg_stat_progress_vacuum p
                LEFT JOIN pg_class c ON c.oid = p.relid
                LEFT JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE p.datname = current_database()
                ORDER BY p.pid
                """
            )
            snapshot["vacuum_tx"]["active_vacuums"] = [dict(r) for r in await cur.fetchall()]
        except Exception:
            await conn.rollback()

        try:
            await cur.execute(
                """
                SELECT
                    round(COALESCE(MAX(EXTRACT(EPOCH FROM (clock_timestamp() - xact_start))) FILTER (WHERE xact_start IS NOT NULL), 0)::numeric, 2)::double precision AS oldest_open_tx_s,
                    round(COALESCE(MAX(EXTRACT(EPOCH FROM (clock_timestamp() - xact_start))) FILTER (WHERE state = 'idle in transaction' AND xact_start IS NOT NULL), 0)::numeric, 2)::double precision AS oldest_idle_in_tx_s
                FROM pg_stat_activity
                WHERE datname = current_database()
                  AND pid <> pg_backend_pid()
                """
            )
            tx_row = await cur.fetchone()
            if tx_row:
                snapshot["vacuum_tx"]["oldest_open_tx_s"] = float(tx_row["oldest_open_tx_s"] or 0.0)
                snapshot["vacuum_tx"]["oldest_idle_in_tx_s"] = float(tx_row["oldest_idle_in_tx_s"] or 0.0)
        except Exception:
            await conn.rollback()

        try:
            await cur.execute(
                "SELECT age(datfrozenxid)::bigint AS xid_age FROM pg_database WHERE datname = current_database()"
            )
            xid_row = await cur.fetchone()
            if xid_row and xid_row["xid_age"] is not None:
                xid_age = int(xid_row["xid_age"])
                snapshot["vacuum_tx"]["xid_age"] = xid_age
                snapshot["vacuum_tx"]["xid_wraparound_pct"] = compute_xid_wraparound_pct(xid_age)
        except Exception:
            await conn.rollback()

        try:
            await cur.execute(
                """
                SELECT
                    schemaname || '.' || relname AS table_name,
                    COALESCE(n_live_tup, 0)::bigint AS n_live_tup,
                    COALESCE(n_dead_tup, 0)::bigint AS n_dead_tup,
                    COALESCE(last_autovacuum, last_vacuum)::text AS last_vacuum
                FROM pg_stat_user_tables
                WHERE schemaname IN ('public', 'workload_sim')
                  AND (COALESCE(n_live_tup, 0) + COALESCE(n_dead_tup, 0)) > 0
                ORDER BY n_dead_tup DESC, n_live_tup DESC
                LIMIT 10
                """
            )
            dead_tables = []
            for r in await cur.fetchall():
                item = dict(r)
                item["dead_tuple_pct"] = compute_dead_tuple_pct(
                    int(item["n_live_tup"]), int(item["n_dead_tup"])
                )
                dead_tables.append(item)
            dead_tables.sort(key=lambda t: (t["dead_tuple_pct"], t["n_dead_tup"]), reverse=True)
            snapshot["vacuum_tx"]["dead_tables"] = dead_tables
        except Exception:
            await conn.rollback()

        # 12. Storage & WAL footprint
        try:
            await cur.execute(
                """
                SELECT
                    pg_database_size(current_database())::bigint AS db_bytes,
                    pg_size_pretty(pg_database_size(current_database())) AS db_pretty
                """
            )
            sz_row = await cur.fetchone()
            if sz_row:
                snapshot["storage"]["database_size_bytes"] = int(sz_row["db_bytes"] or 0)
                snapshot["storage"]["database_size_pretty"] = str(sz_row["db_pretty"] or "-")
        except Exception:
            await conn.rollback()

        try:
            await cur.execute(
                """
                SELECT
                    n.nspname || '.' || c.relname AS table_name,
                    pg_size_pretty(pg_relation_size(c.oid)) AS heap_pretty,
                    pg_size_pretty(pg_indexes_size(c.oid)) AS index_pretty,
                    pg_size_pretty(pg_total_relation_size(c.oid)) AS total_pretty,
                    pg_total_relation_size(c.oid)::bigint AS total_bytes
                FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname IN ('public', 'workload_sim')
                  AND c.relkind IN ('r', 'p')
                ORDER BY pg_total_relation_size(c.oid) DESC
                LIMIT 10
                """
            )
            snapshot["storage"]["top_tables"] = [dict(r) for r in await cur.fetchall()]
        except Exception:
            await conn.rollback()

        try:
            await cur.execute(
                """
                SELECT
                    COUNT(*)::int AS file_count,
                    COALESCE(SUM(size), 0)::bigint AS total_bytes,
                    pg_size_pretty(COALESCE(SUM(size), 0)::bigint) AS total_pretty
                FROM pg_ls_waldir()
                """
            )
            wd_row = await cur.fetchone()
            if wd_row:
                snapshot["storage"]["wal_dir"] = {
                    "available": True,
                    "hint": None,
                    "file_count": int(wd_row["file_count"] or 0),
                    "total_bytes": int(wd_row["total_bytes"] or 0),
                    "total_pretty": str(wd_row["total_pretty"] or "0 bytes"),
                }
        except Exception as exc:
            await conn.rollback()
            snapshot["storage"]["wal_dir"] = {
                "available": False,
                "hint": (
                    "pg_ls_waldir() requires extra grant from admin: "
                    "GRANT EXECUTE ON FUNCTION pg_ls_waldir() TO pagila_sim;"
                ),
                "error": str(exc).splitlines()[0],
                "file_count": 0,
                "total_bytes": 0,
                "total_pretty": "-",
            }

    # 13. Isolated PG 18 per-backend I/O for both workloads
    snapshot["backend_io_oltp"] = await collect_backend_io(conn, "pagila-sim:worker")
    snapshot["backend_io_catalog"] = await collect_backend_io(conn, "pagila-sim:catalog")

    return snapshot
