"""Two-phase real-movie & actor ETL workload manager (Web -> staging -> public.*).

Runs independently on its own connection pool (application_name='pagila-sim:catalog')
so catalog imports can run standalone or alongside the main OLTP workload.
"""

from __future__ import annotations

import asyncio
import json
import time
from collections import deque
from decimal import Decimal
from typing import Any, Awaitable, Callable, Literal

from pagila_sim.catalog_fetcher import (
    FetchedFilm,
    iter_tmdb_film_batches,
    iter_wikidata_film_batches,
    map_genres_to_pagila_categories,
    map_language_to_pagila,
)
from pagila_sim.config import CatalogImportRequest, CatalogLoadRequest, Settings
from pagila_sim.db import DatabasePools
from pagila_sim.schema import count_pending_staged, is_catalog_schema_initialized
from pagila_sim.telemetry import (
    BackendIoTracker,
    BackendWalTracker,
    collect_backend_wal,
    collect_catalog_pg_snapshot,
    collect_db_monitor_snapshot,
    compute_catalog_pg_delta,
    parse_lsn,
)


async def _read_wal_lsn_bytes(conn: Any) -> int | None:
    try:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                SELECT CASE
                    WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn()::text
                    ELSE pg_current_wal_lsn()::text
                END
                """
            )
            row = await cur.fetchone()
            return parse_lsn(str(row[0])) if row and row[0] else None
    except Exception:
        await conn.rollback()
        return None


def _pricing_for_runtime(runtime_minutes: int) -> tuple[int, Decimal, Decimal]:
    """Derive realistic Pagila rental_duration, rental_rate, and replacement_cost."""
    if runtime_minutes >= 140:
        return 5, Decimal("4.99"), Decimal("24.99")
    if runtime_minutes >= 100:
        return 4, Decimal("2.99"), Decimal("19.99")
    return 3, Decimal("0.99"), Decimal("14.99")


class CatalogETLManager:
    """Orchestrates fast staging (COPY) and parallel promotion into public.* tables."""

    CHUNK_SIZE = 15

    def __init__(
        self,
        pools: DatabasePools,
        settings: Settings,
        *,
        on_catalog_updated: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        self.pools = pools
        self.settings = settings
        self.on_catalog_updated = on_catalog_updated

        self.status: Literal[
            "idle", "staging", "loading", "cancelling", "completed", "failed"
        ] = "idle"
        self.batch_id: int | None = None
        self.source: str = "tmdb"
        self.year_from: int = 2020
        self.year_to: int = 2026
        self.requested_count: int = 0
        self.staged_count: int = 0
        self.loaded_films: int = 0
        self.loaded_actors: int = 0
        self.loaded_film_actors: int = 0
        self.loaded_film_categories: int = 0
        self.loaded_inventory: int = 0
        self.stage_seconds: float = 0.0
        self.load_seconds: float = 0.0
        self.load_wal_bytes: int | None = None
        self.load_wal_records: int | None = None
        self.load_wal_fpi: int | None = None
        self.load_wal_buffers_full: int | None = None
        self.cluster_load_wal_bytes: int | None = None
        self.wal_source: str = "cluster_lsn"
        self.error_message: str | None = None
        self.hit_api_limit: bool = False
        self.recent_titles: deque[dict[str, Any]] = deque(maxlen=12)

        # Live telemetry, chart series & WebSocket pub/sub
        self.pg_before: dict[str, Any] | None = None
        self.pg_latest: dict[str, Any] | None = None
        self.pg_delta: dict[str, Any] = {}
        self.pg_monitor: dict[str, Any] | None = None
        self.wal_bytes_per_sec: float | None = None
        self.io_read_bytes_per_sec: float | None = None
        self.io_write_bytes_per_sec: float | None = None
        self.evictions_per_sec: float | None = None
        self._prev_cluster_evictions: int | None = None
        self._ckpt_req_before: int | None = None
        self.ckpt_requested_delta: int = 0
        self.active_load_workers: int = 0
        self._job_wal_tracker = BackendWalTracker()
        self._phase2_wal_tracker = BackendWalTracker()
        self._io_tracker = BackendIoTracker()
        self._phase2_active: bool = False
        self.history_series: deque[dict[str, Any]] = deque(maxlen=180)
        self._subscribers: set[asyncio.Queue[dict[str, Any]]] = set()
        self._telemetry_task: asyncio.Task[None] | None = None
        self._telemetry_stop = asyncio.Event()
        self._job_started_monotonic: float = 0.0
        self._prev_sample_time: float | None = None
        self._prev_wal_bytes: int | None = None
        self._prev_staged: int = 0
        self._prev_loaded_films: int = 0
        self._prev_total_rows: int = 0

        self._cancel_event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self._lock = asyncio.Lock()

    def subscribe(self) -> asyncio.Queue[dict[str, Any]]:
        q: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=10)
        self._subscribers.add(q)
        return q

    def unsubscribe(self, q: asyncio.Queue[dict[str, Any]]) -> None:
        self._subscribers.discard(q)

    def _broadcast(self, payload: dict[str, Any]) -> None:
        for q in list(self._subscribers):
            if q.full():
                try:
                    q.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            try:
                q.put_nowait(payload)
            except asyncio.QueueFull:
                pass

    def _total_prod_rows(self) -> int:
        return (
            self.loaded_films
            + self.loaded_actors
            + self.loaded_film_actors
            + self.loaded_film_categories
            + self.loaded_inventory
        )

    def is_busy(self) -> bool:
        return self.status in ("staging", "loading", "cancelling")

    def _reset_live_counters(
        self,
        *,
        batch_id: int | None,
        source: str,
        year_from: int,
        year_to: int,
        requested_count: int,
    ) -> None:
        self.batch_id = batch_id
        self.source = source
        self.year_from = year_from
        self.year_to = year_to
        self.requested_count = requested_count
        self.staged_count = 0
        self.loaded_films = 0
        self.loaded_actors = 0
        self.loaded_film_categories = 0
        self.loaded_film_actors = 0
        self.loaded_inventory = 0
        self.stage_seconds = 0.0
        self.load_seconds = 0.0
        self.load_wal_bytes = None
        self.load_wal_records = None
        self.load_wal_fpi = None
        self.load_wal_buffers_full = None
        self.cluster_load_wal_bytes = None
        self.wal_source = "cluster_lsn"
        self.error_message = None
        self.hit_api_limit = False
        self.recent_titles.clear()
        self.history_series.clear()
        self.pg_before = None
        self.pg_delta = {}
        self.wal_bytes_per_sec = None
        self.io_read_bytes_per_sec = None
        self.io_write_bytes_per_sec = None
        self.evictions_per_sec = None
        self._prev_cluster_evictions = None
        self._ckpt_req_before = None
        self.ckpt_requested_delta = 0
        self.active_load_workers = 0
        self._job_wal_tracker.reset()
        self._phase2_wal_tracker.reset()
        self._io_tracker.reset()
        self._phase2_active = False
        self._job_started_monotonic = time.monotonic()
        self._prev_sample_time = self._job_started_monotonic
        self._prev_wal_bytes = None
        self._prev_staged = 0
        self._prev_loaded_films = 0
        self._prev_total_rows = 0
        self._telemetry_stop.clear()
        self._cancel_event.clear()

    async def start_import(self, req: CatalogImportRequest) -> int:
        """Start Phase 1 (Web -> catalog_staging) and optionally Phase 2 (staging -> public.*)."""
        async with self._lock:
            if self.is_busy():
                raise RuntimeError(f"Catalog ETL is currently busy ({self.status}).")

            if req.source == "tmdb" and not self.settings.tmdb_api_key.strip():
                raise RuntimeError(
                    "TMDB_API_KEY is not configured in .env. "
                    "Add a free TMDB API key or switch Source to 'wikidata'."
                )

            async with self.pools.telemetry_pool.connection() as conn:
                if not await is_catalog_schema_initialized(conn):
                    raise RuntimeError(
                        "Catalog ETL tables are missing in 'workload_sim'. "
                        "Run 'pagila-sim init' or click 'Upgrade workload_sim' in the UI first."
                    )

            async with self.pools.catalog_pool.connection() as conn:
                async with conn.transaction():
                    async with conn.cursor() as cur:
                        await cur.execute(
                            """
                            INSERT INTO workload_sim.catalog_batches (
                                source, year_from, year_to, requested_count, status
                            )
                            VALUES (%s, %s, %s, %s, 'staging')
                            RETURNING batch_id
                            """,
                            (req.source, req.year_from, req.year_to, req.count),
                        )
                        batch_id = int((await cur.fetchone())[0])

            self._reset_live_counters(
                batch_id=batch_id,
                source=req.source,
                year_from=req.year_from,
                year_to=req.year_to,
                requested_count=req.count,
            )
            self.status = "staging"
            self._task = asyncio.create_task(self._run_import_job(batch_id, req))
            return batch_id

    async def start_load(self, req: CatalogLoadRequest) -> dict[str, Any]:
        """Promote pending rows in workload_sim.catalog_staging into public.* tables."""
        async with self._lock:
            if self.is_busy():
                raise RuntimeError(f"Catalog ETL is currently busy ({self.status}).")

            async with self.pools.telemetry_pool.connection() as conn:
                if not await is_catalog_schema_initialized(conn):
                    raise RuntimeError(
                        "Catalog ETL tables are missing in 'workload_sim'. "
                        "Run 'pagila-sim init' or click 'Upgrade workload_sim' in the UI first."
                    )
                pending = await count_pending_staged(conn, batch_id=req.batch_id)
                if pending <= 0:
                    raise RuntimeError("No pending staged films waiting to be loaded.")

            self._reset_live_counters(
                batch_id=req.batch_id,
                source="staging",
                year_from=0,
                year_to=0,
                requested_count=pending,
            )
            self.staged_count = pending
            self.status = "loading"
            self._task = asyncio.create_task(self._run_load_only_job(req))
            return {"pending_count": pending, "batch_id": req.batch_id}

    async def cancel(self) -> None:
        """Request graceful cancellation of the active ETL job."""
        if self.is_busy():
            self.status = "cancelling"
            self._cancel_event.set()

    async def shutdown(self) -> None:
        """Cancel and await the active background ETL task on app shutdown."""
        self._telemetry_stop.set()
        if self._task and not self._task.done():
            self._cancel_event.set()
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
        self._task = None
        if self._telemetry_task and not self._telemetry_task.done():
            self._telemetry_task.cancel()
            await asyncio.gather(self._telemetry_task, return_exceptions=True)
        self._telemetry_task = None
        if self.is_busy():
            self.status = "idle"

    async def wait_until_done(
        self,
        on_tick: Callable[[dict[str, Any]], None] | None = None,
        poll_interval: float = 0.5,
    ) -> dict[str, Any]:
        """Wait for an active ETL task to complete (used by CLI)."""
        while self._task is not None and not self._task.done():
            if on_tick is not None:
                on_tick(self.get_state())
            await asyncio.sleep(poll_interval)
        if on_tick is not None:
            on_tick(self.get_state())
        return self.get_state()

    async def _load_existing_film_keys(self) -> set[tuple[str, int]]:
        keys: set[tuple[str, int]] = set()
        async with self.pools.catalog_pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT lower(title), release_year FROM public.film WHERE release_year IS NOT NULL"
                )
                for title, year in await cur.fetchall():
                    if title and year is not None:
                        keys.add((str(title).strip(), int(year)))

                await cur.execute(
                    "SELECT lower(title), release_year FROM workload_sim.catalog_staging"
                )
                for title, year in await cur.fetchall():
                    if title and year is not None:
                        keys.add((str(title).strip(), int(year)))
        return keys

    async def _copy_stage_batch(
        self,
        batch_id: int,
        films: list[FetchedFilm],
        copies_per_store: int,
    ) -> None:
        if not films:
            return
        async with self.pools.catalog_pool.connection() as conn:
            async with conn.transaction():
                async with conn.cursor() as cur:
                    async with cur.copy(
                        """
                        COPY workload_sim.catalog_staging (
                            batch_id, external_id, source, title, description,
                            release_year, runtime_minutes, mpaa_rating,
                            original_language, genres_json, actors_json, copies_per_store
                        ) FROM STDIN
                        """
                    ) as copy:
                        for f in films:
                            actors_payload = [
                                {"first_name": a.first_name, "last_name": a.last_name}
                                for a in f.actors
                            ]
                            await copy.write_row(
                                (
                                    batch_id,
                                    f.external_id,
                                    f.source,
                                    f.title,
                                    f.description,
                                    f.release_year,
                                    f.runtime_minutes,
                                    f.mpaa_rating,
                                    f.original_language,
                                    json.dumps(f.genres),
                                    json.dumps(actors_payload),
                                    copies_per_store,
                                )
                            )

    async def _start_telemetry(self) -> None:
        try:
            async with self.pools.telemetry_pool.connection() as conn:
                snap = await collect_catalog_pg_snapshot(conn)
                mon = await collect_db_monitor_snapshot(conn)
            self.pg_before = snap
            self.pg_latest = snap
            self.pg_monitor = mon
            self.pg_delta = {}
            self._job_wal_tracker.seed(snap.get("backend_wal"))
            self._io_tracker.seed(mon.get("backend_io_catalog"))
            self._prev_cluster_evictions = int(
                ((mon.get("pg_stat_io") or {}).get("totals") or {}).get("evictions") or 0
            )
            cp_init = mon.get("checkpointer") or {}
            if cp_init.get("available"):
                self._ckpt_req_before = int(cp_init.get("num_requested") or 0)
            self._prev_wal_bytes = (snap.get("wal") or {}).get("lsn_bytes")
            self._prev_sample_time = time.monotonic()
        except Exception:
            pass
        self._telemetry_stop.clear()
        self._telemetry_task = asyncio.create_task(self._telemetry_loop())
        self._broadcast(self.get_state())

    async def _stop_telemetry(self) -> None:
        self._telemetry_stop.set()
        if self._telemetry_task is not None:
            self._telemetry_task.cancel()
            await asyncio.gather(self._telemetry_task, return_exceptions=True)
            self._telemetry_task = None
        snap = None
        mon = None
        try:
            await asyncio.sleep(0.03)
            async with self.pools.telemetry_pool.connection() as conn:
                snap = await collect_catalog_pg_snapshot(conn)
                mon = await collect_db_monitor_snapshot(conn)
            self.pg_latest = snap
            self.pg_monitor = mon
        except Exception:
            pass
        self._record_series_point(snap, mon)
        self.wal_bytes_per_sec = 0.0
        self.io_read_bytes_per_sec = 0.0
        self.io_write_bytes_per_sec = 0.0
        self.evictions_per_sec = 0.0
        self._broadcast(self.get_state())

    def _record_series_point(
        self,
        snap: dict[str, Any] | None = None,
        mon: dict[str, Any] | None = None,
    ) -> None:
        now = time.monotonic()
        elapsed = max(0.0, now - self._job_started_monotonic)
        dt = max(0.1, now - self._prev_sample_time) if self._prev_sample_time else 1.0

        delta_staged = max(0, self.staged_count - self._prev_staged)
        delta_films = max(0, self.loaded_films - self._prev_loaded_films)
        total_rows = self.staged_count + self._total_prod_rows()
        delta_rows = max(0, total_rows - self._prev_total_rows)

        if snap is not None:
            lsn_bytes = (snap.get("wal") or {}).get("lsn_bytes")
            backend_wal = snap.get("backend_wal")
            if backend_wal and backend_wal.get("available"):
                tick_wal = self._job_wal_tracker.update(backend_wal)
                if self._phase2_active:
                    self._phase2_wal_tracker.update(backend_wal)
                self.wal_bytes_per_sec = round(tick_wal["wal_bytes"] / dt, 1)
            elif (
                lsn_bytes is not None
                and self._prev_wal_bytes is not None
                and now > (self._prev_sample_time or now)
            ):
                delta_wal = max(0, lsn_bytes - self._prev_wal_bytes)
                self.wal_bytes_per_sec = round(delta_wal / dt, 1)
            self._prev_wal_bytes = lsn_bytes
            self.pg_delta = compute_catalog_pg_delta(
                self.pg_before,
                snap,
                backend_wal_totals=self._job_wal_tracker.totals(),
            )

        if mon is not None:
            backend_io = mon.get("backend_io_catalog")
            if backend_io and backend_io.get("available"):
                tick_io = self._io_tracker.update(backend_io)
                self.io_read_bytes_per_sec = round(float(tick_io["read_bytes"]) / dt, 1)
                self.io_write_bytes_per_sec = round(float(tick_io["write_bytes"]) / dt, 1)
            cur_evict = int(
                ((mon.get("pg_stat_io") or {}).get("totals") or {}).get("evictions") or 0
            )
            if self._prev_cluster_evictions is not None:
                self.evictions_per_sec = round(
                    max(0, cur_evict - self._prev_cluster_evictions) / dt, 2
                )
            self._prev_cluster_evictions = cur_evict
            cp_cur = mon.get("checkpointer") or {}
            if cp_cur.get("available") and self._ckpt_req_before is not None:
                self.ckpt_requested_delta = max(
                    0, int(cp_cur.get("num_requested") or 0) - self._ckpt_req_before
                )

        self._prev_sample_time = now
        self._prev_staged = self.staged_count
        self._prev_loaded_films = self.loaded_films
        self._prev_total_rows = total_rows

        sess_sum = (mon or self.pg_monitor or {}).get("sessions_summary") or {}
        io_read_kb_s = round((self.io_read_bytes_per_sec or 0.0) / 1024.0, 1)
        io_write_kb_s = round((self.io_write_bytes_per_sec or 0.0) / 1024.0, 1)

        self.history_series.append(
            {
                "elapsed_s": round(elapsed, 1),
                "stage_films_s": round(delta_staged / dt, 1),
                "load_films_s": round(delta_films / dt, 1),
                "rows_per_sec": round(delta_rows / dt, 1),
                "wal_kb_s": round((self.wal_bytes_per_sec or 0.0) / 1024.0, 1),
                "io_read_kb_s": io_read_kb_s,
                "io_write_kb_s": io_write_kb_s,
                "io_total_kb_s": round(io_read_kb_s + io_write_kb_s, 1),
                "waiting_sessions": int(sess_sum.get("waiting") or 0),
                "blocked_sessions": int(sess_sum.get("blocked") or 0),
                "evictions_per_sec": round(self.evictions_per_sec or 0.0, 2),
                "catalog_workers": self.active_load_workers,
                "staged_count": self.staged_count,
                "loaded_films": self.loaded_films,
            }
        )

    async def _telemetry_loop(self) -> None:
        try:
            while not self._telemetry_stop.is_set():
                snap = None
                mon = None
                try:
                    async with self.pools.telemetry_pool.connection() as conn:
                        snap = await collect_catalog_pg_snapshot(conn)
                        mon = await collect_db_monitor_snapshot(conn)
                    self.pg_latest = snap
                    self.pg_monitor = mon
                except Exception:
                    pass

                self._record_series_point(snap, mon)
                self._broadcast(self.get_state())

                try:
                    await asyncio.wait_for(self._telemetry_stop.wait(), timeout=1.0)
                except asyncio.TimeoutError:
                    pass
        except asyncio.CancelledError:
            return

    async def _run_import_job(self, batch_id: int, req: CatalogImportRequest) -> None:
        t_stage = time.perf_counter()
        await self._start_telemetry()
        try:
            existing_keys = await self._load_existing_film_keys()

            if req.source == "tmdb":
                stream = iter_tmdb_film_batches(
                    api_key=self.settings.tmdb_api_key,
                    count=req.count,
                    year_from=req.year_from,
                    year_to=req.year_to,
                    max_actors_per_film=req.max_actors_per_film,
                    existing_film_keys=existing_keys,
                    concurrency=self.settings.catalog_fetch_concurrency,
                    cancel_event=self._cancel_event,
                )
            else:
                stream = iter_wikidata_film_batches(
                    count=req.count,
                    year_from=req.year_from,
                    year_to=req.year_to,
                    max_actors_per_film=req.max_actors_per_film,
                    existing_film_keys=existing_keys,
                    cancel_event=self._cancel_event,
                )

            async for batch in stream:
                if self._cancel_event.is_set():
                    break
                await self._copy_stage_batch(batch_id, batch, req.copies_per_store)
                self.staged_count += len(batch)
                self.stage_seconds = round(time.perf_counter() - t_stage, 3)
                for film in batch[-4:]:
                    self.recent_titles.appendleft(
                        {
                            "phase": "staged",
                            "title": film.title,
                            "year": film.release_year,
                            "actors": len(film.actors),
                            "rating": film.mpaa_rating,
                        }
                    )

            self.stage_seconds = round(time.perf_counter() - t_stage, 3)
            if not self._cancel_event.is_set() and self.staged_count < req.count:
                self.hit_api_limit = True

            # Persist Phase 1 metrics
            new_status = "cancelled" if self._cancel_event.is_set() else ("loading" if (req.auto_load and self.staged_count > 0) else "staged")
            async with self.pools.catalog_pool.connection() as conn:
                async with conn.transaction():
                    async with conn.cursor() as cur:
                        await cur.execute(
                            """
                            UPDATE workload_sim.catalog_batches
                            SET status = %s,
                                staged_count = %s,
                                stage_seconds = %s,
                                ended_at = CASE WHEN %s IN ('staged', 'cancelled') THEN clock_timestamp() ELSE ended_at END
                            WHERE batch_id = %s
                            """,
                            (new_status, self.staged_count, self.stage_seconds, new_status, batch_id),
                        )

            if self._cancel_event.is_set():
                self.status = "idle"
                return

            if req.auto_load and self.staged_count > 0:
                await self._promote_staged_rows(
                    batch_id=batch_id,
                    load_workers=req.load_workers,
                )
            else:
                self.status = "completed"

        except Exception as exc:
            self.stage_seconds = round(time.perf_counter() - t_stage, 3)
            self.error_message = str(exc).splitlines()[0]
            self.status = "failed"
            try:
                async with self.pools.catalog_pool.connection() as conn:
                    async with conn.transaction():
                        async with conn.cursor() as cur:
                            await cur.execute(
                                """
                                UPDATE workload_sim.catalog_batches
                                SET status = 'failed',
                                    staged_count = %s,
                                    stage_seconds = %s,
                                    error_message = %s,
                                    ended_at = clock_timestamp()
                                WHERE batch_id = %s
                                """,
                                (self.staged_count, self.stage_seconds, self.error_message, batch_id),
                            )
            except Exception:
                pass
        finally:
            self.active_load_workers = 0
            await self._stop_telemetry()

    async def _run_load_only_job(self, req: CatalogLoadRequest) -> None:
        await self._start_telemetry()
        try:
            await self._promote_staged_rows(
                batch_id=req.batch_id,
                load_workers=req.load_workers,
            )
        except Exception as exc:
            self.error_message = str(exc).splitlines()[0]
            self.status = "failed"
        finally:
            self.active_load_workers = 0
            await self._stop_telemetry()

    async def _promote_staged_rows(
        self,
        *,
        batch_id: int | None,
        load_workers: int,
    ) -> None:
        from psycopg.rows import dict_row

        self.status = "loading"
        t_load = time.perf_counter()

        async with self.pools.telemetry_pool.connection() as conn:
            wal_before = await _read_wal_lsn_bytes(conn)
            phase2_seed = await collect_backend_wal(conn, "pagila-sim:catalog")
        self._phase2_wal_tracker.seed(phase2_seed)
        self._phase2_active = True

        # Fetch pending staged rows & Pagila reference tables
        async with self.pools.catalog_pool.connection() as conn:
            async with conn.cursor(row_factory=dict_row) as cur:
                if batch_id is not None:
                    await cur.execute(
                        """
                        SELECT staging_id, batch_id, title, description, release_year,
                               runtime_minutes, mpaa_rating, original_language,
                               genres_json, actors_json, copies_per_store
                        FROM workload_sim.catalog_staging
                        WHERE loaded_at IS NULL AND batch_id = %s
                        ORDER BY staging_id
                        """,
                        (batch_id,),
                    )
                else:
                    await cur.execute(
                        """
                        SELECT staging_id, batch_id, title, description, release_year,
                               runtime_minutes, mpaa_rating, original_language,
                               genres_json, actors_json, copies_per_store
                        FROM workload_sim.catalog_staging
                        WHERE loaded_at IS NULL
                        ORDER BY staging_id
                        """
                    )
                staged_rows = [dict(r) for r in await cur.fetchall()]

            async with conn.cursor() as cur:
                await cur.execute("SELECT name, category_id FROM public.category")
                categories_map = {str(n): int(cid) for n, cid in await cur.fetchall()}

                await cur.execute("SELECT name, language_id FROM public.language")
                languages_map = {str(n): int(lid) for n, lid in await cur.fetchall()}

                await cur.execute("SELECT store_id FROM public.store ORDER BY store_id")
                store_ids = [int(r[0]) for r in await cur.fetchall()]

                await cur.execute(
                    "SELECT upper(first_name), upper(last_name), actor_id FROM public.actor"
                )
                actor_map: dict[tuple[str, str], int] = {
                    (str(fn), str(ln)): int(aid) for fn, ln, aid in await cur.fetchall()
                }

        if not staged_rows:
            self.status = "completed"
            return

        # Step 2a: Deduplicate & bulk-insert all new actors once (prevents parallel races)
        new_actor_entries: dict[tuple[str, str], tuple[str, str, int]] = {}
        for row in staged_rows:
            row_batch_id = int(row["batch_id"])
            actors_list = row["actors_json"] if isinstance(row["actors_json"], list) else json.loads(row["actors_json"] or "[]")
            for actor in actors_list:
                fn = str(actor.get("first_name") or "").strip()
                ln = str(actor.get("last_name") or "").strip()
                if not fn or not ln:
                    continue
                akey = (fn.upper(), ln.upper())
                if akey not in actor_map and akey not in new_actor_entries:
                    new_actor_entries[akey] = (fn, ln, row_batch_id)

        batch_actor_counts: dict[int, int] = {}
        if new_actor_entries:
            first_names = [v[0] for v in new_actor_entries.values()]
            last_names = [v[1] for v in new_actor_entries.values()]
            actor_batch_ids = [v[2] for v in new_actor_entries.values()]
            key_to_batch = {
                (fn.upper(), ln.upper()): bid
                for fn, ln, bid in zip(first_names, last_names, actor_batch_ids)
            }

            async with self.pools.catalog_pool.connection() as conn:
                async with conn.transaction():
                    async with conn.cursor() as cur:
                        await cur.execute(
                            """
                            INSERT INTO public.actor (first_name, last_name)
                            SELECT fn, ln
                            FROM unnest(%s::text[], %s::text[]) AS t(fn, ln)
                            RETURNING actor_id, first_name, last_name
                            """,
                            (first_names, last_names),
                        )
                        inserted_actors = await cur.fetchall()

                        batch_actor_rows: list[tuple[int, int]] = []
                        for aid, fn, ln in inserted_actors:
                            akey = (str(fn).upper(), str(ln).upper())
                            actor_map[akey] = int(aid)
                            bid = key_to_batch.get(akey, int(staged_rows[0]["batch_id"]))
                            batch_actor_rows.append((bid, int(aid)))
                            batch_actor_counts[bid] = batch_actor_counts.get(bid, 0) + 1

                        if batch_actor_rows:
                            async with cur.copy(
                                "COPY workload_sim.batch_actors (batch_id, actor_id) FROM STDIN"
                            ) as copy:
                                for pair in batch_actor_rows:
                                    await copy.write_row(pair)

            self.loaded_actors = len(inserted_actors)

        # Step 2b: Fan out film + link + inventory inserts across parallel catalog workers
        queue: asyncio.Queue[list[dict[str, Any]]] = asyncio.Queue()
        for idx in range(0, len(staged_rows), self.CHUNK_SIZE):
            queue.put_nowait(staged_rows[idx : idx + self.CHUNK_SIZE])

        per_batch_stats: dict[int, dict[str, int]] = {}
        for bid, cnt in batch_actor_counts.items():
            per_batch_stats.setdefault(
                bid,
                {"films": 0, "actors": 0, "film_actors": 0, "film_categories": 0, "inventory": 0},
            )["actors"] += cnt

        worker_count = min(max(1, load_workers), max(1, queue.qsize()))

        async def _load_worker() -> None:
            while not self._cancel_event.is_set():
                try:
                    chunk = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return

                async with self.pools.catalog_pool.connection() as conn:
                    async with conn.transaction():
                        async with conn.cursor() as cur:
                            batch_film_rows: list[tuple[int, int]] = []
                            batch_inv_rows: list[tuple[int, int]] = []

                            for row in chunk:
                                row_bid = int(row["batch_id"])
                                bstats = per_batch_stats.setdefault(
                                    row_bid,
                                    {
                                        "films": 0,
                                        "actors": 0,
                                        "film_actors": 0,
                                        "film_categories": 0,
                                        "inventory": 0,
                                    },
                                )

                                title = str(row["title"])
                                desc = str(row["description"] or "")
                                rel_year = int(row["release_year"])
                                runtime = int(row["runtime_minutes"] or 100)
                                rating = str(row["mpaa_rating"] or "PG-13")
                                lang_id = map_language_to_pagila(
                                    row.get("original_language"), languages_map
                                )
                                rental_dur, rental_rate, repl_cost = _pricing_for_runtime(runtime)

                                # Omit PG 18 VIRTUAL generated column `length_hours`; explicitly compute `fulltext`
                                await cur.execute(
                                    """
                                    INSERT INTO public.film (
                                        title, description, release_year, language_id,
                                        original_language_id, rental_duration, rental_rate,
                                        length, replacement_cost, rating, fulltext
                                    )
                                    VALUES (
                                        %s, %s, %s, %s,
                                        %s, %s, %s,
                                        %s, %s, %s::mpaa_rating,
                                        to_tsvector('english', coalesce(%s, '') || ' ' || coalesce(%s, ''))
                                    )
                                    RETURNING film_id
                                    """,
                                    (
                                        title,
                                        desc,
                                        rel_year,
                                        lang_id,
                                        lang_id,
                                        rental_dur,
                                        rental_rate,
                                        runtime,
                                        repl_cost,
                                        rating,
                                        title,
                                        desc,
                                    ),
                                )
                                film_id = int((await cur.fetchone())[0])
                                batch_film_rows.append((row_bid, film_id))
                                bstats["films"] += 1
                                self.loaded_films += 1

                                # Link actors
                                actors_list = (
                                    row["actors_json"]
                                    if isinstance(row["actors_json"], list)
                                    else json.loads(row["actors_json"] or "[]")
                                )
                                actor_ids: list[int] = []
                                seen_aids: set[int] = set()
                                for actor in actors_list:
                                    fn = str(actor.get("first_name") or "").strip().upper()
                                    ln = str(actor.get("last_name") or "").strip().upper()
                                    aid = actor_map.get((fn, ln))
                                    if aid is not None and aid not in seen_aids:
                                        seen_aids.add(aid)
                                        actor_ids.append(aid)

                                for aid in actor_ids:
                                    await cur.execute(
                                        """
                                        INSERT INTO public.film_actor (actor_id, film_id)
                                        VALUES (%s, %s)
                                        ON CONFLICT DO NOTHING
                                        """,
                                        (aid, film_id),
                                    )
                                bstats["film_actors"] += len(actor_ids)
                                self.loaded_film_actors += len(actor_ids)

                                # Link categories (existing public.category rows only)
                                genres_list = (
                                    row["genres_json"]
                                    if isinstance(row["genres_json"], list)
                                    else json.loads(row["genres_json"] or "[]")
                                )
                                cat_ids = map_genres_to_pagila_categories(
                                    [str(g) for g in genres_list], categories_map
                                )
                                for cid in cat_ids:
                                    await cur.execute(
                                        """
                                        INSERT INTO public.film_category (film_id, category_id)
                                        VALUES (%s, %s)
                                        ON CONFLICT DO NOTHING
                                        """,
                                        (film_id, cid),
                                    )
                                bstats["film_categories"] += len(cat_ids)
                                self.loaded_film_categories += len(cat_ids)

                                # Stock inventory copies across every store
                                copies = max(1, int(row.get("copies_per_store") or 2))
                                inv_added = 0
                                for sid in store_ids:
                                    for _ in range(copies):
                                        await cur.execute(
                                            """
                                            INSERT INTO public.inventory (film_id, store_id)
                                            VALUES (%s, %s)
                                            RETURNING inventory_id
                                            """,
                                            (film_id, sid),
                                        )
                                        inv_id = int((await cur.fetchone())[0])
                                        batch_inv_rows.append((row_bid, inv_id))
                                        inv_added += 1
                                bstats["inventory"] += inv_added
                                self.loaded_inventory += inv_added

                                # Mark staged row promoted
                                await cur.execute(
                                    """
                                    UPDATE workload_sim.catalog_staging
                                    SET loaded_at = clock_timestamp(),
                                        loaded_film_id = %s
                                    WHERE staging_id = %s
                                    """,
                                    (film_id, int(row["staging_id"])),
                                )

                                self.recent_titles.appendleft(
                                    {
                                        "phase": "loaded",
                                        "film_id": film_id,
                                        "title": title,
                                        "year": rel_year,
                                        "actors": len(actor_ids),
                                        "rating": rating,
                                    }
                                )

                            if batch_film_rows:
                                async with cur.copy(
                                    "COPY workload_sim.batch_films (batch_id, film_id) FROM STDIN"
                                ) as copy:
                                    for pair in batch_film_rows:
                                        await copy.write_row(pair)
                            if batch_inv_rows:
                                async with cur.copy(
                                    "COPY workload_sim.batch_inventory (batch_id, inventory_id) FROM STDIN"
                                ) as copy:
                                    for pair in batch_inv_rows:
                                        await copy.write_row(pair)

                self.load_seconds = round(time.perf_counter() - t_load, 3)

        self.active_load_workers = worker_count
        try:
            await asyncio.gather(*(_load_worker() for _ in range(worker_count)))
        finally:
            self.active_load_workers = 0

        self.load_seconds = round(time.perf_counter() - t_load, 3)
        await asyncio.sleep(0.03)
        async with self.pools.telemetry_pool.connection() as conn:
            wal_after = await _read_wal_lsn_bytes(conn)
            phase2_end = await collect_backend_wal(conn, "pagila-sim:catalog")

        self._phase2_active = False
        self._phase2_wal_tracker.update(phase2_end)

        cluster_wal = (
            max(0, wal_after - wal_before)
            if wal_before is not None and wal_after is not None
            else None
        )
        self.cluster_load_wal_bytes = cluster_wal
        if self._phase2_wal_tracker.available:
            t = self._phase2_wal_tracker.totals()
            self.load_wal_bytes = int(t["wal_bytes"])
            self.load_wal_records = int(t["wal_records"])
            self.load_wal_fpi = int(t["wal_fpi"])
            self.load_wal_buffers_full = int(t["wal_buffers_full"])
            self.wal_source = "backend"
        else:
            self.load_wal_bytes = cluster_wal
            self.load_wal_records = None
            self.load_wal_fpi = None
            self.load_wal_buffers_full = None
            self.wal_source = "cluster_lsn"

        final_status = "cancelled" if self._cancel_event.is_set() else "completed"
        affected_batches = set(per_batch_stats.keys())
        if batch_id is not None:
            affected_batches.add(batch_id)

        async with self.pools.catalog_pool.connection() as conn:
            async with conn.transaction():
                async with conn.cursor() as cur:
                    for bid in affected_batches:
                        bs = per_batch_stats.get(
                            bid,
                            {
                                "films": 0,
                                "actors": 0,
                                "film_actors": 0,
                                "film_categories": 0,
                                "inventory": 0,
                            },
                        )
                        await cur.execute(
                            """
                            UPDATE workload_sim.catalog_batches
                            SET status = %s,
                                loaded_films = loaded_films + %s,
                                loaded_actors = loaded_actors + %s,
                                loaded_film_actors = loaded_film_actors + %s,
                                loaded_film_categories = loaded_film_categories + %s,
                                loaded_inventory = loaded_inventory + %s,
                                load_seconds = COALESCE(load_seconds, 0) + %s,
                                load_wal_bytes = COALESCE(load_wal_bytes, 0) + %s,
                                load_wal_records = CASE WHEN %s IS NULL THEN load_wal_records ELSE COALESCE(load_wal_records, 0) + %s END,
                                load_wal_fpi = CASE WHEN %s IS NULL THEN load_wal_fpi ELSE COALESCE(load_wal_fpi, 0) + %s END,
                                load_wal_buffers_full = CASE WHEN %s IS NULL THEN load_wal_buffers_full ELSE COALESCE(load_wal_buffers_full, 0) + %s END,
                                cluster_load_wal_bytes = CASE WHEN %s IS NULL THEN cluster_load_wal_bytes ELSE COALESCE(cluster_load_wal_bytes, 0) + %s END,
                                wal_source = %s,
                                ended_at = clock_timestamp()
                            WHERE batch_id = %s
                            """,
                            (
                                final_status,
                                bs["films"],
                                bs["actors"],
                                bs["film_actors"],
                                bs["film_categories"],
                                bs["inventory"],
                                self.load_seconds,
                                self.load_wal_bytes or 0,
                                self.load_wal_records,
                                self.load_wal_records or 0,
                                self.load_wal_fpi,
                                self.load_wal_fpi or 0,
                                self.load_wal_buffers_full,
                                self.load_wal_buffers_full or 0,
                                self.cluster_load_wal_bytes,
                                self.cluster_load_wal_bytes or 0,
                                self.wal_source,
                                bid,
                            ),
                        )

        self.status = "completed"
        if self.on_catalog_updated is not None:
            try:
                await self.on_catalog_updated()
            except Exception:
                pass

    def get_state(self) -> dict[str, Any]:
        """Return a JSON-serializable live snapshot of the Catalog ETL workload."""
        stage_rate = (
            round(self.staged_count / self.stage_seconds, 1)
            if self.stage_seconds > 0 and self.staged_count > 0
            else 0.0
        )
        load_rate = (
            round(self.loaded_films / self.load_seconds, 1)
            if self.load_seconds > 0 and self.loaded_films > 0
            else 0.0
        )
        return {
            "status": self.status,
            "busy": self.is_busy(),
            "batch_id": self.batch_id,
            "source": self.source,
            "year_from": self.year_from,
            "year_to": self.year_to,
            "requested_count": self.requested_count,
            "staged_count": self.staged_count,
            "loaded_films": self.loaded_films,
            "loaded_actors": self.loaded_actors,
            "loaded_film_actors": self.loaded_film_actors,
            "loaded_film_categories": self.loaded_film_categories,
            "loaded_inventory": self.loaded_inventory,
            "stage_seconds": self.stage_seconds,
            "load_seconds": self.load_seconds,
            "stage_rate": stage_rate,
            "load_rate": load_rate,
            "load_wal_bytes": self.load_wal_bytes,
            "load_wal_records": self.load_wal_records,
            "load_wal_fpi": self.load_wal_fpi,
            "load_wal_buffers_full": self.load_wal_buffers_full,
            "cluster_load_wal_bytes": self.cluster_load_wal_bytes,
            "wal_source": self.wal_source,
            "hit_api_limit": self.hit_api_limit,
            "error_message": self.error_message,
            "recent_titles": list(self.recent_titles),
            "tmdb_configured": bool(self.settings.tmdb_api_key.strip()),
            "total_prod_rows": self._total_prod_rows(),
            "active_load_workers": self.active_load_workers,
            "wal_bytes_per_sec": self.wal_bytes_per_sec,
            "io_read_bytes_per_sec": self.io_read_bytes_per_sec,
            "io_write_bytes_per_sec": self.io_write_bytes_per_sec,
            "evictions_per_sec": self.evictions_per_sec,
            "ckpt_requested_delta": self.ckpt_requested_delta,
            "pg_latest": self.pg_latest,
            "pg_delta": self.pg_delta,
            "pg_monitor": self.pg_monitor,
            "backend_io_totals": self._io_tracker.totals(),
            "series": list(self.history_series),
        }
