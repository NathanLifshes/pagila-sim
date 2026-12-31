"""FastAPI application providing live workload controls, WebSocket metrics, and run comparisons."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Literal

from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from pagila_sim.catalog_loader import CatalogETLManager
from pagila_sim.config import (
    CatalogImportRequest,
    CatalogLoadRequest,
    LiveControlUpdate,
    LoadProfile,
    OperationWeights,
    Settings,
    SpikeRequest,
    list_profiles,
    load_profile,
)
from pagila_sim.db import DatabasePools
from pagila_sim.engine import WorkloadEngine
from pagila_sim.schema import (
    compare_catalog_batches,
    compare_runs,
    count_pending_staged,
    delete_catalog_batch_data,
    delete_run_data,
    get_run_detail,
    get_schema_status,
    init_schema,
    is_catalog_schema_initialized,
    is_schema_initialized,
    list_catalog_batches,
    list_runs,
)
from pagila_sim.telemetry import (
    collect_catalog_pg_snapshot,
    collect_db_monitor_snapshot,
    collect_db_settings,
    collect_pg_snapshot,
)

STATIC_DIR = Path(__file__).parent / "static"


class StartRunRequest(BaseModel):
    """Request payload for starting a workload run from the Web UI or API."""

    profile: str = "steady"
    label: str = ""
    duration_seconds: int | None = Field(default=None, ge=0, le=86400)
    workers: int | None = Field(default=None, ge=1, le=256)
    think_time_ms: int | None = Field(default=None, ge=0, le=10000)
    distribution: Literal["skewed", "uniform"] | None = None
    zipf_exponent: float | None = Field(default=None, ge=1.01, le=3.0)
    weights: OperationWeights | None = None


def create_app(
    settings: Settings | None = None,
    *,
    pools: DatabasePools | None = None,
    engine: WorkloadEngine | None = None,
    catalog_etl: CatalogETLManager | None = None,
) -> FastAPI:
    """Create and configure the FastAPI app (supports dependency injection for tests)."""
    cfg = settings or Settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        managed_pools = pools is None
        db_pools = pools or DatabasePools(cfg.database_url, max_workers=cfg.sim_max_workers)
        sim_engine = engine or WorkloadEngine(db_pools, cfg)
        etl_manager = catalog_etl or CatalogETLManager(
            db_pools, cfg, on_catalog_updated=sim_engine.refresh_catalog
        )
        app.state.settings = cfg
        app.state.pools = db_pools
        app.state.engine = sim_engine
        app.state.catalog_etl = etl_manager
        app.state.db_error = None

        if managed_pools:
            try:
                await db_pools.open()
            except Exception as exc:
                app.state.db_error = str(exc)

        yield

        await etl_manager.shutdown()
        if sim_engine.status != "idle":
            await sim_engine.stop(reason="stopped")
        if managed_pools:
            await db_pools.close()

    app = FastAPI(
        title="Pagila Workload Simulator",
        version="0.1.0",
        lifespan=lifespan,
    )

    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

    @app.middleware("http")
    async def disable_stale_ui_cache(request, call_next):
        response = await call_next(request)
        path = request.url.path
        if path.startswith("/static/") or path in ("/", "/catalog", "/history"):
            response.headers["Cache-Control"] = "no-cache"
        return response

    @app.get("/", include_in_schema=False)
    async def index() -> FileResponse:
        return FileResponse(STATIC_DIR / "index.html")

    @app.get("/catalog", include_in_schema=False)
    async def catalog_page() -> FileResponse:
        return FileResponse(STATIC_DIR / "index.html")

    @app.get("/history", include_in_schema=False)
    async def history_page() -> FileResponse:
        return FileResponse(STATIC_DIR / "index.html")

    @app.get("/api/db/monitor")
    async def api_db_monitor() -> dict[str, Any]:
        db_pools: DatabasePools = app.state.pools
        try:
            if not db_pools._opened:
                await db_pools.open()
            async with db_pools.telemetry_pool.connection() as conn:
                monitor = await collect_db_monitor_snapshot(conn)
            return {"available": True, "monitor": monitor}
        except Exception as exc:
            return {"available": False, "error": str(exc).splitlines()[0], "monitor": None}

    @app.get("/api/db/settings")
    async def api_db_settings() -> dict[str, Any]:
        db_pools: DatabasePools = app.state.pools
        try:
            if not db_pools._opened:
                await db_pools.open()
            async with db_pools.telemetry_pool.connection() as conn:
                return await collect_db_settings(conn)
        except Exception as exc:
            return {
                "available": False,
                "read_only": True,
                "categories": [],
                "total_count": 0,
                "modified_count": 0,
                "settings": [],
                "error": str(exc).splitlines()[0],
            }

    @app.get("/api/status")
    async def get_status() -> dict[str, Any]:
        db_pools: DatabasePools = app.state.pools
        sim_engine: WorkloadEngine = app.state.engine
        profiles = [p.model_dump(mode="json") for p in list_profiles(cfg.sim_profiles_dir)]

        db_info: dict[str, Any] | None = None
        initialized = False
        catalog_schema_ready = False
        pending_staged = 0
        idle_pg_snapshot: dict[str, Any] | None = None
        idle_pg_monitor: dict[str, Any] | None = None
        db_error = app.state.db_error

        try:
            if not db_pools._opened:
                await db_pools.open()
            db_info = await db_pools.check_connection()
            async with db_pools.telemetry_pool.connection() as conn:
                schema_status = await get_schema_status(conn)
                initialized = schema_status["runs_ready"]
                catalog_schema_ready = schema_status["catalog_ready"]
                if catalog_schema_ready:
                    pending_staged = await count_pending_staged(conn)
                if sim_engine.status == "idle":
                    idle_pg_snapshot = await collect_pg_snapshot(conn)
                    idle_pg_monitor = await collect_db_monitor_snapshot(conn)
            app.state.db_error = None
            db_error = None
        except Exception as exc:
            db_error = str(exc)

        if sim_engine.status == "idle" and idle_pg_snapshot is not None:
            sim_engine.pg_latest = idle_pg_snapshot
        if sim_engine.status == "idle" and idle_pg_monitor is not None:
            sim_engine.pg_monitor = idle_pg_monitor

        state = sim_engine.get_state()
        etl_manager: CatalogETLManager = app.state.catalog_etl

        return {
            "db_connected": db_info is not None,
            "db_info": db_info,
            "db_error": db_error,
            "schema_initialized": initialized,
            "catalog_schema_ready": catalog_schema_ready,
            "tmdb_configured": bool(cfg.tmdb_api_key.strip()),
            "pending_staged_count": pending_staged,
            "max_workers": cfg.sim_max_workers,
            "profiles": profiles,
            "engine": state,
            "catalog_etl": etl_manager.get_state(),
        }

    @app.post("/api/init")
    async def initialize_schema() -> dict[str, Any]:
        db_pools: DatabasePools = app.state.pools
        try:
            if not db_pools._opened:
                await db_pools.open()
            async with db_pools.telemetry_pool.connection() as conn:
                await init_schema(conn)
            return {"ok": True, "schema_initialized": True}
        except Exception as exc:
            raise HTTPException(status_code=500, detail=str(exc)) from exc

    @app.post("/api/run/start")
    async def start_run(req: StartRunRequest) -> dict[str, Any]:
        sim_engine: WorkloadEngine = app.state.engine
        try:
            profile: LoadProfile = load_profile(req.profile, cfg.sim_profiles_dir)
        except FileNotFoundError:
            profile = LoadProfile(name=req.profile)

        if req.label:
            profile.label = req.label
        if req.duration_seconds is not None:
            profile.duration_seconds = req.duration_seconds
        if req.workers is not None:
            profile.workers = req.workers
        if req.think_time_ms is not None:
            profile.think_time_ms = req.think_time_ms
        if req.distribution is not None:
            profile.distribution = req.distribution
        if req.zipf_exponent is not None:
            profile.zipf_exponent = req.zipf_exponent
        if req.weights is not None:
            profile.weights = req.weights

        try:
            run_id = await sim_engine.start(profile)
            return {"ok": True, "run_id": run_id, "engine": sim_engine.get_state()}
        except RuntimeError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except Exception as exc:
            raise HTTPException(status_code=500, detail=str(exc)) from exc

    @app.post("/api/run/stop")
    async def stop_run() -> dict[str, Any]:
        sim_engine: WorkloadEngine = app.state.engine
        summary = await sim_engine.stop(reason="stopped")
        return {"ok": True, "summary": summary, "engine": sim_engine.get_state()}

    @app.post("/api/run/pause")
    async def pause_run() -> dict[str, Any]:
        sim_engine: WorkloadEngine = app.state.engine
        await sim_engine.pause()
        return {"ok": True, "engine": sim_engine.get_state()}

    @app.post("/api/run/resume")
    async def resume_run() -> dict[str, Any]:
        sim_engine: WorkloadEngine = app.state.engine
        await sim_engine.resume()
        return {"ok": True, "engine": sim_engine.get_state()}

    @app.patch("/api/run/controls")
    async def update_controls(update: LiveControlUpdate) -> dict[str, Any]:
        sim_engine: WorkloadEngine = app.state.engine
        try:
            state = await sim_engine.apply_live_control(update)
            return {"ok": True, "engine": state}
        except RuntimeError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/run/spike")
    async def trigger_spike(spike: SpikeRequest) -> dict[str, Any]:
        sim_engine: WorkloadEngine = app.state.engine
        try:
            state = await sim_engine.trigger_spike(spike)
            return {"ok": True, "engine": state}
        except RuntimeError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/api/runs")
    async def api_list_runs(limit: int = Query(default=50, ge=1, le=200)) -> dict[str, Any]:
        db_pools: DatabasePools = app.state.pools
        try:
            async with db_pools.telemetry_pool.connection() as conn:
                if not await is_schema_initialized(conn):
                    return {"schema_initialized": False, "runs": []}
                runs = await list_runs(conn, limit=limit)
                return {"schema_initialized": True, "runs": runs}
        except Exception as exc:
            raise HTTPException(status_code=500, detail=str(exc)) from exc

    @app.get("/api/runs/{run_id}")
    async def api_run_detail(run_id: int) -> dict[str, Any]:
        db_pools: DatabasePools = app.state.pools
        async with db_pools.telemetry_pool.connection() as conn:
            detail = await get_run_detail(conn, run_id)
            if not detail:
                raise HTTPException(status_code=404, detail=f"Run {run_id} not found.")
            return detail

    @app.delete("/api/runs/{run_id}/data")
    async def api_delete_run_data(run_id: int) -> dict[str, Any]:
        db_pools: DatabasePools = app.state.pools
        sim_engine: WorkloadEngine = app.state.engine
        if sim_engine.status != "idle" and sim_engine.current_run_id == run_id:
            raise HTTPException(
                status_code=400,
                detail="Cannot delete data for a currently running simulation.",
            )
        async with db_pools.telemetry_pool.connection() as conn:
            result = await delete_run_data(conn, run_id)
            return {"ok": True, **result}

    @app.get("/api/compare")
    async def api_compare_runs(run_a: int = Query(...), run_b: int = Query(...)) -> dict[str, Any]:
        db_pools: DatabasePools = app.state.pools
        try:
            async with db_pools.telemetry_pool.connection() as conn:
                return await compare_runs(conn, run_a, run_b)
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get("/api/catalog/status")
    async def api_catalog_status() -> dict[str, Any]:
        db_pools: DatabasePools = app.state.pools
        etl_manager: CatalogETLManager = app.state.catalog_etl
        catalog_ready = False
        pending_staged = 0
        try:
            async with db_pools.telemetry_pool.connection() as conn:
                catalog_ready = await is_catalog_schema_initialized(conn)
                if catalog_ready:
                    pending_staged = await count_pending_staged(conn)
                if not etl_manager.is_busy():
                    etl_manager.pg_latest = await collect_catalog_pg_snapshot(conn)
                    etl_manager.pg_monitor = await collect_db_monitor_snapshot(conn)
        except Exception:
            pass
        return {
            "catalog_schema_ready": catalog_ready,
            "pending_staged_count": pending_staged,
            "tmdb_configured": bool(cfg.tmdb_api_key.strip()),
            "etl": etl_manager.get_state(),
        }

    @app.get("/api/catalog/compare")
    async def api_compare_catalog_batches(
        batch_a: int = Query(...),
        batch_b: int = Query(...),
    ) -> dict[str, Any]:
        db_pools: DatabasePools = app.state.pools
        try:
            async with db_pools.telemetry_pool.connection() as conn:
                return await compare_catalog_batches(conn, batch_a, batch_b)
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.post("/api/catalog/import")
    async def api_catalog_import(req: CatalogImportRequest) -> dict[str, Any]:
        etl_manager: CatalogETLManager = app.state.catalog_etl
        try:
            batch_id = await etl_manager.start_import(req)
            return {"ok": True, "batch_id": batch_id, "etl": etl_manager.get_state()}
        except RuntimeError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except Exception as exc:
            raise HTTPException(status_code=500, detail=str(exc)) from exc

    @app.post("/api/catalog/load")
    async def api_catalog_load(req: CatalogLoadRequest) -> dict[str, Any]:
        etl_manager: CatalogETLManager = app.state.catalog_etl
        try:
            info = await etl_manager.start_load(req)
            return {"ok": True, **info, "etl": etl_manager.get_state()}
        except RuntimeError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except Exception as exc:
            raise HTTPException(status_code=500, detail=str(exc)) from exc

    @app.post("/api/catalog/cancel")
    async def api_catalog_cancel() -> dict[str, Any]:
        etl_manager: CatalogETLManager = app.state.catalog_etl
        await etl_manager.cancel()
        return {"ok": True, "etl": etl_manager.get_state()}

    @app.get("/api/catalog/batches")
    async def api_list_catalog_batches(limit: int = Query(default=50, ge=1, le=200)) -> dict[str, Any]:
        db_pools: DatabasePools = app.state.pools
        try:
            async with db_pools.telemetry_pool.connection() as conn:
                if not await is_catalog_schema_initialized(conn):
                    return {"catalog_schema_ready": False, "pending_staged_count": 0, "batches": []}
                batches = await list_catalog_batches(conn, limit=limit)
                pending = await count_pending_staged(conn)
                return {
                    "catalog_schema_ready": True,
                    "pending_staged_count": pending,
                    "batches": batches,
                }
        except Exception as exc:
            raise HTTPException(status_code=500, detail=str(exc)) from exc

    @app.delete("/api/catalog/batches/{batch_id}/data")
    async def api_delete_catalog_batch(batch_id: int) -> dict[str, Any]:
        db_pools: DatabasePools = app.state.pools
        etl_manager: CatalogETLManager = app.state.catalog_etl
        if etl_manager.is_busy() and etl_manager.batch_id == batch_id:
            raise HTTPException(
                status_code=400,
                detail="Cannot delete data for a currently running catalog batch.",
            )
        async with db_pools.telemetry_pool.connection() as conn:
            result = await delete_catalog_batch_data(conn, batch_id)
            return {"ok": True, **result}

    @app.websocket("/ws/live")
    async def ws_live(websocket: WebSocket) -> None:
        await websocket.accept()
        db_pools: DatabasePools = app.state.pools
        sim_engine: WorkloadEngine = app.state.engine
        queue = sim_engine.subscribe()
        try:
            await websocket.send_json(sim_engine.get_state())
            while True:
                try:
                    payload = await asyncio.wait_for(queue.get(), timeout=3.0)
                    await websocket.send_json(payload)
                except asyncio.TimeoutError:
                    if sim_engine.status == "idle":
                        try:
                            async with db_pools.telemetry_pool.connection() as conn:
                                sim_engine.pg_latest = await collect_pg_snapshot(conn)
                                sim_engine.pg_monitor = await collect_db_monitor_snapshot(conn)
                        except Exception:
                            pass
                    await websocket.send_json(sim_engine.get_state())
        except WebSocketDisconnect:
            pass
        finally:
            sim_engine.unsubscribe(queue)

    @app.websocket("/ws/catalog")
    async def ws_catalog(websocket: WebSocket) -> None:
        await websocket.accept()
        db_pools: DatabasePools = app.state.pools
        etl_manager: CatalogETLManager = app.state.catalog_etl
        queue = etl_manager.subscribe()

        async def _wrap(etl_state: dict[str, Any]) -> dict[str, Any]:
            pending = 0
            try:
                async with db_pools.telemetry_pool.connection() as conn:
                    if await is_catalog_schema_initialized(conn):
                        pending = await count_pending_staged(conn)
            except Exception:
                pass
            return {
                "pending_staged_count": pending,
                "tmdb_configured": bool(cfg.tmdb_api_key.strip()),
                "etl": etl_state,
            }

        try:
            await websocket.send_json(await _wrap(etl_manager.get_state()))
            while True:
                try:
                    payload = await asyncio.wait_for(queue.get(), timeout=3.0)
                    await websocket.send_json(await _wrap(payload))
                except asyncio.TimeoutError:
                    if not etl_manager.is_busy():
                        try:
                            async with db_pools.telemetry_pool.connection() as conn:
                                etl_manager.pg_latest = await collect_catalog_pg_snapshot(conn)
                                etl_manager.pg_monitor = await collect_db_monitor_snapshot(conn)
                        except Exception:
                            pass
                    await websocket.send_json(await _wrap(etl_manager.get_state()))
        except WebSocketDisconnect:
            pass
        finally:
            etl_manager.unsubscribe(queue)

    return app


app = create_app()
