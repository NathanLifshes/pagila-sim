"""Async OLTP workload execution engine with live dynamic controls and telemetry streaming."""

from __future__ import annotations

import asyncio
import random
import time
from collections import deque
from datetime import datetime
from typing import Any, Callable, Literal

from pagila_sim.config import (
    LiveControlUpdate,
    LoadProfile,
    OperationWeights,
    Settings,
    SpikeRequest,
)
from pagila_sim.db import DatabasePools
from pagila_sim.metrics import MetricsTracker
from pagila_sim.operations import OPERATION_DISPATCH
from pagila_sim.sampler import PagilaCatalog, load_pagila_catalog
from pagila_sim.schema import (
    create_run_record,
    finalize_run_record,
    flush_run_artifacts,
    is_schema_initialized,
)
from pagila_sim.telemetry import (
    BackendIoTracker,
    BackendWalTracker,
    collect_db_monitor_snapshot,
    collect_pg_snapshot,
    compute_pg_delta,
)


class WorkloadEngine:
    """Orchestrates concurrent async OLTP workers, load phases, telemetry, and run history."""

    ARTIFACT_FLUSH_THRESHOLD = 2000

    def __init__(self, pools: DatabasePools, settings: Settings) -> None:
        self.pools = pools
        self.settings = settings

        self.status: Literal["idle", "starting", "running", "paused", "stopping"] = "idle"
        self.current_run_id: int | None = None
        self.profile: LoadProfile | None = None
        self.catalog: PagilaCatalog | None = None
        self.metrics: MetricsTracker | None = None

        # Live-mutable runtime controls
        self.target_workers: int = 0
        self.think_time_ms: int = 0
        self.distribution: Literal["skewed", "uniform"] = "skewed"
        self.zipf_exponent: float = 1.15
        self.weights: OperationWeights = OperationWeights()
        self.current_phase: str = "idle"
        self._manual_override: bool = False

        # On-demand spike state
        self._spike_until: float | None = None
        self._pre_spike_workers: int | None = None
        self._pre_spike_think_ms: int | None = None

        # Worker lifecycle & coordination
        self._stop_event = asyncio.Event()
        self._resume_event = asyncio.Event()
        self._resume_event.set()
        self._workers: list[tuple[asyncio.Event, asyncio.Task[None]]] = []
        self._coordinator_task: asyncio.Task[None] | None = None
        self._telemetry_task: asyncio.Task[None] | None = None
        self._lock = asyncio.Lock()

        # Artifact buffers (flushed via COPY on telemetry pool so OLTP path stays clean)
        self._pending_rentals: list[int] = []
        self._pending_payments: list[tuple[int, datetime]] = []
        self._total_inserted_rentals: int = 0
        self._total_inserted_payments: int = 0

        # Telemetry & live time-series for dashboard charts
        self.pg_before: dict[str, Any] | None = None
        self.pg_latest: dict[str, Any] | None = None
        self.pg_delta: dict[str, Any] = {}
        self.pg_monitor: dict[str, Any] | None = None
        self._prev_wal_bytes: int | None = None
        self._prev_wal_time: float | None = None
        self.wal_bytes_per_sec: float | None = None
        self.io_read_bytes_per_sec: float | None = None
        self.io_write_bytes_per_sec: float | None = None
        self.evictions_per_sec: float | None = None
        self._prev_cluster_evictions: int | None = None
        self._ckpt_req_before: int | None = None
        self.ckpt_requested_delta: int = 0
        self._wal_tracker = BackendWalTracker()
        self._io_tracker = BackendIoTracker()
        self.history_series: deque[dict[str, Any]] = deque(maxlen=180)
        self._subscribers: set[asyncio.Queue[dict[str, Any]]] = set()
        self._last_completed_summary: dict[str, Any] | None = None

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

    async def start(self, profile: LoadProfile) -> int:
        """Start a new workload run using the supplied LoadProfile."""
        async with self._lock:
            if self.status not in ("idle",):
                raise RuntimeError(f"Cannot start a new run while engine is '{self.status}'.")

            async with self.pools.telemetry_pool.connection() as conn:
                if not await is_schema_initialized(conn):
                    raise RuntimeError(
                        "Schema 'workload_sim' is not initialized. "
                        "Run 'pagila-sim init' or click 'Initialize Schema' in the UI first."
                    )

            self.status = "starting"
            self.profile = profile.model_copy(deep=True)
            self.target_workers = min(profile.workers, self.settings.sim_max_workers)
            self.think_time_ms = profile.think_time_ms
            self.distribution = profile.distribution
            self.zipf_exponent = profile.zipf_exponent
            self.weights = profile.weights.model_copy(deep=True)
            self.current_phase = profile.phases[0].name if profile.phases else profile.mode
            self._manual_override = False
            self._spike_until = None
            self._pre_spike_workers = None
            self._pre_spike_think_ms = None
            self._pending_rentals.clear()
            self._pending_payments.clear()
            self._total_inserted_rentals = 0
            self._total_inserted_payments = 0
            self.history_series.clear()
            self._prev_wal_bytes = None
            self._prev_wal_time = None
            self.wal_bytes_per_sec = None
            self.io_read_bytes_per_sec = None
            self.io_write_bytes_per_sec = None
            self.evictions_per_sec = None
            self._prev_cluster_evictions = None
            self._ckpt_req_before = None
            self.ckpt_requested_delta = 0

            self._stop_event.clear()
            self._resume_event.set()

            async with self.pools.telemetry_pool.connection() as conn:
                self.catalog = await load_pagila_catalog(
                    conn, zipf_exponent=self.zipf_exponent
                )
                self.pg_before = await collect_pg_snapshot(conn)
                self.pg_latest = self.pg_before
                self.pg_delta = {}
                self._wal_tracker.seed(self.pg_before.get("backend_wal"))
                self.pg_monitor = await collect_db_monitor_snapshot(conn)
                self._io_tracker.seed(self.pg_monitor.get("backend_io_oltp"))
                self._prev_cluster_evictions = int(
                    ((self.pg_monitor.get("pg_stat_io") or {}).get("totals") or {}).get(
                        "evictions"
                    )
                    or 0
                )
                cp_init = self.pg_monitor.get("checkpointer") or {}
                if cp_init.get("available"):
                    self._ckpt_req_before = int(cp_init.get("num_requested") or 0)
                self._prev_wal_bytes = (self.pg_before.get("wal") or {}).get("lsn_bytes")
                self._prev_wal_time = time.monotonic()

                self.current_run_id = await create_run_record(
                    conn,
                    label=profile.label,
                    profile_name=profile.name,
                    mode=profile.mode,
                    config_dict=profile.model_dump(mode="json"),
                    pg_before=self.pg_before,
                )

            self.metrics = MetricsTracker(window_seconds=5.0)
            self.status = "running"

            await self._reconcile_workers()
            self._coordinator_task = asyncio.create_task(self._coordinator_loop())
            self._telemetry_task = asyncio.create_task(self._telemetry_loop())
            self._broadcast(self.get_state())
            return self.current_run_id

    async def stop(self, reason: str = "completed") -> dict[str, Any] | None:
        """Gracefully stop the active workload run, flush artifacts, and finalize DB stats."""
        if self.status == "idle":
            return self._last_completed_summary

        self.status = "stopping"
        self._stop_event.set()
        self._resume_event.set()
        self._broadcast(self.get_state())

        # Stop all workers cleanly
        for worker_stop, _ in self._workers:
            worker_stop.set()
        worker_tasks = [t for _, t in self._workers]
        if worker_tasks:
            await asyncio.gather(*worker_tasks, return_exceptions=True)
        self._workers.clear()

        # Cancel background coordinator/telemetry if not calling from inside coordinator
        current_task = asyncio.current_task()
        if self._coordinator_task and self._coordinator_task is not current_task:
            self._coordinator_task.cancel()
            await asyncio.gather(self._coordinator_task, return_exceptions=True)
        self._coordinator_task = None

        if self._telemetry_task and self._telemetry_task is not current_task:
            self._telemetry_task.cancel()
            await asyncio.gather(self._telemetry_task, return_exceptions=True)
        self._telemetry_task = None

        summary = self.metrics.final_summary() if self.metrics else {}
        elapsed = summary.get("elapsed_seconds", 0.0)

        run_id = self.current_run_id
        if run_id is not None:
            try:
                # Allow PostgreSQL backend stats collector to publish final counters
                await asyncio.sleep(0.03)
                async with self.pools.telemetry_pool.connection() as conn:
                    await self._flush_artifacts_with_conn(conn, run_id)
                    pg_after = await collect_pg_snapshot(conn)
                    self._wal_tracker.update(pg_after.get("backend_wal"))
                    mon_after = await collect_db_monitor_snapshot(conn)
                    self._io_tracker.update(mon_after.get("backend_io_oltp"))
                    cp_after = mon_after.get("checkpointer") or {}
                    if cp_after.get("available") and self._ckpt_req_before is not None:
                        self.ckpt_requested_delta = max(
                            0, int(cp_after.get("num_requested") or 0) - self._ckpt_req_before
                        )
                    self.pg_monitor = mon_after
                    pg_delta = compute_pg_delta(
                        self.pg_before,
                        pg_after,
                        backend_wal_totals=self._wal_tracker.totals(),
                    )
                    self.pg_latest = pg_after
                    self.pg_delta = pg_delta
                    await finalize_run_record(
                        conn,
                        run_id=run_id,
                        status=reason,
                        duration_seconds=elapsed,
                        summary=summary,
                        pg_after=pg_after,
                        pg_delta=pg_delta,
                        inserted_rentals=self._total_inserted_rentals,
                        inserted_payments=self._total_inserted_payments,
                    )
            except Exception:
                pass

        summary["run_id"] = run_id
        summary["status"] = reason
        summary["inserted_rentals"] = self._total_inserted_rentals
        summary["inserted_payments"] = self._total_inserted_payments
        summary["pg_delta"] = self.pg_delta
        self._last_completed_summary = summary

        self.status = "idle"
        self.current_phase = "idle"
        self._spike_until = None
        self._broadcast(self.get_state())
        return summary

    async def pause(self) -> None:
        if self.status == "running":
            self.status = "paused"
            self._resume_event.clear()
            self._broadcast(self.get_state())

    async def resume(self) -> None:
        if self.status == "paused":
            self.status = "running"
            self._resume_event.set()
            self._broadcast(self.get_state())

    async def apply_live_control(self, update: LiveControlUpdate) -> dict[str, Any]:
        """Apply real-time load adjustments from the Web UI dashboard."""
        if self.status not in ("running", "paused"):
            raise RuntimeError("No active run to modify.")

        if update.workers is not None:
            self.target_workers = min(update.workers, self.settings.sim_max_workers)
            self._manual_override = True
            self._spike_until = None
        if update.think_time_ms is not None:
            self.think_time_ms = update.think_time_ms
            self._manual_override = True
        if update.distribution is not None:
            self.distribution = update.distribution
        if update.zipf_exponent is not None:
            self.zipf_exponent = update.zipf_exponent
            if self.catalog is not None:
                self.catalog.set_zipf_exponent(self.zipf_exponent)
        if update.weights is not None:
            self.weights = update.weights.model_copy(deep=True)

        await self._reconcile_workers()
        state = self.get_state()
        self._broadcast(state)
        return state

    async def trigger_spike(self, spike: SpikeRequest) -> dict[str, Any]:
        """Trigger a temporary high-concurrency burst and auto-restore afterwards."""
        if self.status not in ("running", "paused"):
            raise RuntimeError("Start a workload run before triggering a spike.")

        if self._spike_until is None:
            self._pre_spike_workers = self.target_workers
            self._pre_spike_think_ms = self.think_time_ms

        self.target_workers = min(spike.workers, self.settings.sim_max_workers)
        self.think_time_ms = spike.think_time_ms
        self._spike_until = time.monotonic() + spike.duration_seconds
        self.current_phase = f"manual_spike ({spike.workers}w)"
        await self._reconcile_workers()

        state = self.get_state()
        self._broadcast(state)
        return state

    async def refresh_catalog(self) -> None:
        """Reload Pagila reference IDs if an OLTP run is active so newly imported films appear."""
        if self.status not in ("running", "paused"):
            return
        try:
            async with self.pools.telemetry_pool.connection() as conn:
                new_catalog = await load_pagila_catalog(
                    conn, zipf_exponent=self.zipf_exponent
                )
            self.catalog = new_catalog
        except Exception:
            pass

    async def wait_until_idle(
        self,
        on_tick: Callable[[dict[str, Any]], None] | None = None,
        poll_interval: float = 0.5,
    ) -> dict[str, Any] | None:
        """Wait for an active run to finish (used by the CLI headless runner)."""
        while self.status != "idle":
            if on_tick is not None:
                on_tick(self.get_state())
            await asyncio.sleep(poll_interval)
        return self._last_completed_summary

    async def _reconcile_workers(self) -> None:
        """Scale async worker tasks up or down cleanly to match target_workers."""
        # Remove finished worker handles first
        self._workers = [(ev, t) for ev, t in self._workers if not t.done()]

        while len(self._workers) < self.target_workers and not self._stop_event.is_set():
            worker_idx = len(self._workers) + 1
            worker_stop = asyncio.Event()
            task = asyncio.create_task(self._worker_loop(worker_idx, worker_stop))
            self._workers.append((worker_stop, task))

        while len(self._workers) > self.target_workers:
            worker_stop, _ = self._workers.pop()
            worker_stop.set()

    def _pick_operation(self, rng: random.Random) -> str:
        weights_dict = self.weights.as_dict()
        names = list(weights_dict.keys())
        weights = list(weights_dict.values())
        return rng.choices(names, weights=weights, k=1)[0]

    async def _worker_loop(self, worker_id: int, worker_stop: asyncio.Event) -> None:
        rng = random.Random((self.current_run_id or 1) * 10_000 + worker_id)
        while not self._stop_event.is_set() and not worker_stop.is_set():
            await self._resume_event.wait()
            if self._stop_event.is_set() or worker_stop.is_set():
                break

            op_name = self._pick_operation(rng)
            op_fn = OPERATION_DISPATCH[op_name]
            t0 = time.perf_counter()

            try:
                async with self.pools.worker_pool.connection() as conn:
                    assert self.catalog is not None
                    outcome = await op_fn(conn, self.catalog, self.distribution, rng)

                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                if self.metrics is not None:
                    self.metrics.record_success(op_name, elapsed_ms)

                if outcome.rental_id is not None:
                    self._pending_rentals.append(outcome.rental_id)
                    self._total_inserted_rentals += 1
                if outcome.payment_id is not None and outcome.payment_date is not None:
                    self._pending_payments.append(
                        (outcome.payment_id, outcome.payment_date)
                    )
                    self._total_inserted_payments += 1

            except asyncio.CancelledError:
                break
            except Exception as exc:
                if self.metrics is not None:
                    sqlstate = getattr(exc, "sqlstate", None) or "APP"
                    self.metrics.record_error(
                        op_name,
                        sqlstate=sqlstate,
                        message=str(exc),
                    )

            think_ms = self.think_time_ms
            if think_ms > 0 and not self._stop_event.is_set() and not worker_stop.is_set():
                # Jitter think time +/- 25% for realistic arrival distribution
                jittered = rng.uniform(think_ms * 0.75, think_ms * 1.25) / 1000.0
                try:
                    await asyncio.wait_for(self._stop_event.wait(), timeout=jittered)
                except asyncio.TimeoutError:
                    pass

    async def _coordinator_loop(self) -> None:
        """Drive timed duration, ramp/spike phases, and manual spike expiration."""
        assert self.profile is not None
        assert self.metrics is not None
        start_time = self.metrics.started_monotonic

        try:
            while not self._stop_event.is_set():
                now = time.monotonic()
                elapsed = now - start_time

                # 1. Handle on-demand spike expiration
                if self._spike_until is not None and now >= self._spike_until:
                    self._spike_until = None
                    if self._pre_spike_workers is not None:
                        self.target_workers = self._pre_spike_workers
                    if self._pre_spike_think_ms is not None:
                        self.think_time_ms = self._pre_spike_think_ms
                    self._pre_spike_workers = None
                    self._pre_spike_think_ms = None
                    self.current_phase = self.profile.mode
                    await self._reconcile_workers()

                # 2. Drive profile phases when no manual override or spike is active
                elif (
                    self.profile.phases
                    and not self._manual_override
                    and self._spike_until is None
                    and self.status == "running"
                ):
                    cursor = 0.0
                    active_phase = self.profile.phases[-1]
                    for phase in self.profile.phases:
                        cursor += phase.duration_seconds
                        if elapsed < cursor:
                            active_phase = phase
                            break
                    desired_workers = min(
                        active_phase.workers, self.settings.sim_max_workers
                    )
                    if (
                        self.current_phase != active_phase.name
                        or self.target_workers != desired_workers
                        or self.think_time_ms != active_phase.think_time_ms
                    ):
                        self.current_phase = active_phase.name
                        self.target_workers = desired_workers
                        self.think_time_ms = active_phase.think_time_ms
                        await self._reconcile_workers()

                # 3. Stop cleanly when timed duration finishes
                if (
                    self.profile.duration_seconds > 0
                    and elapsed >= self.profile.duration_seconds
                ):
                    await self.stop(reason="completed")
                    return

                await asyncio.sleep(0.5)
        except asyncio.CancelledError:
            return

    async def _telemetry_loop(self) -> None:
        """Poll Postgres telemetry, flush large artifact buffers, and stream WebSocket updates."""
        try:
            while not self._stop_event.is_set():
                try:
                    async with self.pools.telemetry_pool.connection() as conn:
                        snap = await collect_pg_snapshot(conn)
                        now = time.monotonic()
                        dt = max(0.1, now - self._prev_wal_time) if self._prev_wal_time else 1.0
                        lsn_bytes = (snap.get("wal") or {}).get("lsn_bytes")
                        backend_wal = snap.get("backend_wal")
                        if backend_wal and backend_wal.get("available"):
                            tick_wal = self._wal_tracker.update(backend_wal)
                            self.wal_bytes_per_sec = round(tick_wal["wal_bytes"] / dt, 1)
                        elif (
                            lsn_bytes is not None
                            and self._prev_wal_bytes is not None
                            and self._prev_wal_time is not None
                            and now > self._prev_wal_time
                        ):
                            delta_wal = max(0, lsn_bytes - self._prev_wal_bytes)
                            self.wal_bytes_per_sec = round(delta_wal / dt, 1)
                        self._prev_wal_bytes = lsn_bytes
                        self._prev_wal_time = now

                        self.pg_latest = snap
                        self.pg_delta = compute_pg_delta(
                            self.pg_before,
                            snap,
                            backend_wal_totals=self._wal_tracker.totals(),
                        )

                        mon = await collect_db_monitor_snapshot(conn)
                        backend_io = mon.get("backend_io_oltp")
                        if backend_io and backend_io.get("available"):
                            tick_io = self._io_tracker.update(backend_io)
                            self.io_read_bytes_per_sec = round(float(tick_io["read_bytes"]) / dt, 1)
                            self.io_write_bytes_per_sec = round(float(tick_io["write_bytes"]) / dt, 1)
                        cur_evict = int(
                            ((mon.get("pg_stat_io") or {}).get("totals") or {}).get("evictions")
                            or 0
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
                        self.pg_monitor = mon

                        # Periodically flush large artifact buffers to bound RAM
                        if (
                            self.current_run_id is not None
                            and (
                                len(self._pending_rentals) >= self.ARTIFACT_FLUSH_THRESHOLD
                                or len(self._pending_payments) >= self.ARTIFACT_FLUSH_THRESHOLD
                            )
                        ):
                            await self._flush_artifacts_with_conn(conn, self.current_run_id)
                except Exception:
                    pass

                state = self.get_state()
                metrics_snap = state.get("metrics") or {}
                window = metrics_snap.get("window") or {}
                sess_sum = (self.pg_monitor or {}).get("sessions_summary") or {}
                self.history_series.append(
                    {
                        "elapsed_s": metrics_snap.get("elapsed_seconds", 0),
                        "tps": window.get("tps", 0),
                        "errors_per_sec": window.get("errors_per_sec", 0),
                        "p50_ms": window.get("p50_ms") or 0,
                        "p95_ms": window.get("p95_ms") or 0,
                        "p99_ms": window.get("p99_ms") or 0,
                        "workers": state["controls"]["active_workers"],
                        "wal_kb_s": round((self.wal_bytes_per_sec or 0.0) / 1024.0, 1),
                        "active_sessions": int(sess_sum.get("active") or 0),
                        "waiting_sessions": int(sess_sum.get("waiting") or 0),
                        "blocked_sessions": int(sess_sum.get("blocked") or 0),
                        "io_read_kb_s": round((self.io_read_bytes_per_sec or 0.0) / 1024.0, 1),
                        "io_write_kb_s": round((self.io_write_bytes_per_sec or 0.0) / 1024.0, 1),
                        "evictions_per_sec": round(self.evictions_per_sec or 0.0, 2),
                    }
                )
                state["series"] = list(self.history_series)
                self._broadcast(state)

                try:
                    await asyncio.wait_for(
                        self._stop_event.wait(),
                        timeout=self.settings.telemetry_interval_seconds,
                    )
                except asyncio.TimeoutError:
                    pass
        except asyncio.CancelledError:
            return

    async def _flush_artifacts_with_conn(self, conn: Any, run_id: int) -> None:
        if not self._pending_rentals and not self._pending_payments:
            return
        rentals_batch = self._pending_rentals[:]
        payments_batch = self._pending_payments[:]
        self._pending_rentals.clear()
        self._pending_payments.clear()
        await flush_run_artifacts(conn, run_id, rentals_batch, payments_batch)

    def get_state(self) -> dict[str, Any]:
        """Return a JSON-serializable live snapshot of engine status, controls, and telemetry."""
        active_workers = sum(1 for _, t in self._workers if not t.done())
        spike_remaining = (
            max(0.0, round(self._spike_until - time.monotonic(), 1))
            if self._spike_until is not None
            else 0.0
        )
        return {
            "status": self.status,
            "run_id": self.current_run_id,
            "profile": self.profile.model_dump(mode="json") if self.profile else None,
            "current_phase": self.current_phase,
            "spike_remaining_seconds": spike_remaining,
            "controls": {
                "target_workers": self.target_workers,
                "active_workers": active_workers,
                "max_workers": self.settings.sim_max_workers,
                "think_time_ms": self.think_time_ms,
                "distribution": self.distribution,
                "zipf_exponent": self.zipf_exponent,
                "weights": self.weights.as_dict(),
            },
            "artifacts": {
                "inserted_rentals": self._total_inserted_rentals,
                "inserted_payments": self._total_inserted_payments,
            },
            "metrics": self.metrics.live_snapshot() if self.metrics else None,
            "pg_latest": self.pg_latest,
            "pg_delta": self.pg_delta,
            "pg_monitor": self.pg_monitor,
            "backend_io_totals": self._io_tracker.totals(),
            "wal_bytes_per_sec": self.wal_bytes_per_sec,
            "io_read_bytes_per_sec": self.io_read_bytes_per_sec,
            "io_write_bytes_per_sec": self.io_write_bytes_per_sec,
            "evictions_per_sec": self.evictions_per_sec,
            "ckpt_requested_delta": self.ckpt_requested_delta,
            "series": list(self.history_series),
        }
