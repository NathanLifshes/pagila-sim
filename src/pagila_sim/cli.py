"""Typer + Rich CLI for headless runs, Web UI server, run comparisons, and selective cleanup."""

from __future__ import annotations

import asyncio
import csv
import json
import signal
import sys
from pathlib import Path
from typing import Any, Coroutine, Literal, TypeVar

import typer
import uvicorn
from rich.console import Console
from rich.live import Live
from rich.panel import Panel
from rich.table import Table

from pagila_sim.catalog_loader import CatalogETLManager
from pagila_sim.config import (
    CatalogImportRequest,
    CatalogLoadRequest,
    Settings,
    list_profiles,
    load_profile,
)
from pagila_sim.db import DatabasePools
from pagila_sim.engine import WorkloadEngine
from pagila_sim.schema import (
    compare_runs,
    delete_catalog_batch_data,
    delete_run_data,
    init_schema,
    is_catalog_schema_initialized,
    is_schema_initialized,
    list_catalog_batches,
    list_runs,
)

app = typer.Typer(
    name="pagila-sim",
    help="PostgreSQL 18 Pagila OLTP workload simulator and DBA performance lab.",
    no_args_is_help=True,
)
console = Console()
_T = TypeVar("_T")


def _run_async(coro: Coroutine[Any, Any, _T]) -> _T:
    """Run an async coroutine using SelectorEventLoop on Windows for psycopg v3 compatibility."""
    if sys.platform == "win32":
        return asyncio.run(coro, loop_factory=asyncio.SelectorEventLoop)
    return asyncio.run(coro)


def _fmt_bytes(num: int | float | None) -> str:
    if num is None:
        return "-"
    val = float(num)
    for unit in ("B", "KB", "MB", "GB"):
        if abs(val) < 1024.0:
            return f"{val:.1f} {unit}"
        val /= 1024.0
    return f"{val:.2f} TB"


def _fmt_num(val: float | int | None, suffix: str = "") -> str:
    if val is None:
        return "-"
    if isinstance(val, int):
        return f"{val:,}{suffix}"
    return f"{val:.2f}{suffix}"


def _fmt_pct(pct: float | None, *, lower_is_better: bool = False) -> str:
    if pct is None:
        return "-"
    good = (pct < 0) if lower_is_better else (pct > 0)
    color = "green" if good else ("red" if pct != 0 else "dim")
    sign = "+" if pct > 0 else ""
    return f"[{color}]{sign}{pct:.1f}%[/{color}]"


def _render_live_panel(state: dict[str, Any]) -> Panel:
    metrics = state.get("metrics") or {}
    window = metrics.get("window") or {}
    overall = metrics.get("overall") or {}
    controls = state.get("controls") or {}
    pg_delta = state.get("pg_delta") or {}
    artifacts = state.get("artifacts") or {}

    table = Table(expand=True, show_header=True, header_style="bold cyan")
    table.add_column("Operation")
    table.add_column("Count", justify="right")
    table.add_column("Errors", justify="right")
    table.add_column("Avg (ms)", justify="right")
    table.add_column("p50 (ms)", justify="right")
    table.add_column("p95 (ms)", justify="right")
    table.add_column("p99 (ms)", justify="right")

    for op_name, stats in (metrics.get("operations") or {}).items():
        err_style = "bold red" if stats.get("errors", 0) > 0 else "dim"
        table.add_row(
            op_name,
            f"{stats.get('count', 0):,}",
            f"[{err_style}]{stats.get('errors', 0):,}[/{err_style}]",
            _fmt_num(stats.get("avg_ms")),
            _fmt_num(stats.get("p50_ms")),
            _fmt_num(stats.get("p95_ms")),
            _fmt_num(stats.get("p99_ms")),
        )

    subtitle = (
        f"Run #{state.get('run_id')} | Phase: {state.get('current_phase')} | "
        f"Workers: {controls.get('active_workers')}/{controls.get('target_workers')} | "
        f"Dist: {controls.get('distribution')} | "
        f"Live TPS: {window.get('tps', 0)} | "
        f"p95: {_fmt_num(window.get('p95_ms'), 'ms')} | "
        f"WAL: {_fmt_bytes(pg_delta.get('wal_bytes'))} | "
        f"Cache Hit: {_fmt_num(pg_delta.get('cache_hit_ratio'), '%')} | "
        f"Inserted R/P: {artifacts.get('inserted_rentals', 0)}/{artifacts.get('inserted_payments', 0)}"
    )
    title = (
        f"[bold]pagila-sim[/bold] ({state.get('status')}) — "
        f"Elapsed {metrics.get('elapsed_seconds', 0)}s | Total Ops {overall.get('count', 0):,}"
    )
    return Panel(table, title=title, subtitle=subtitle, border_style="blue")


def _export_summary(
    summary: dict[str, Any],
    *,
    export_json: Path | None,
    export_csv: Path | None,
) -> None:
    if export_json:
        export_json.parent.mkdir(parents=True, exist_ok=True)
        export_json.write_text(
            json.dumps(summary, indent=2, default=str),
            encoding="utf-8",
        )
        console.print(f"[green]Exported JSON report:[/green] {export_json}")

    if export_csv:
        export_csv.parent.mkdir(parents=True, exist_ok=True)
        ops = summary.get("operations") or {}
        with export_csv.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(
                fh,
                fieldnames=[
                    "run_id",
                    "operation",
                    "count",
                    "errors",
                    "avg_ms",
                    "p50_ms",
                    "p95_ms",
                    "p99_ms",
                    "min_ms",
                    "max_ms",
                ],
            )
            writer.writeheader()
            for op_name, stats in ops.items():
                writer.writerow({"run_id": summary.get("run_id"), "operation": op_name, **stats})
        console.print(f"[green]Exported CSV report:[/green] {export_csv}")


@app.command()
def init() -> None:
    """Create the isolated workload_sim schema in Pagila."""
    settings = Settings()

    async def _run() -> None:
        pools = DatabasePools(settings.database_url, max_workers=2)
        await pools.open()
        try:
            info = await pools.check_connection()
            async with pools.telemetry_pool.connection() as conn:
                await init_schema(conn)
            console.print(
                f"[bold green]Initialized schema 'workload_sim'[/bold green] "
                f"on [cyan]{info['database']}[/cyan] (PostgreSQL {info['server_version']}, user={info['user']})."
            )
        finally:
            await pools.close()

    _run_async(_run())


@app.command()
def serve(
    host: str = typer.Option("0.0.0.0", help="Bind host for the FastAPI Web UI."),
    port: int | None = typer.Option(None, help="Bind port (defaults to SIM_PORT / 8080)."),
) -> None:
    """Launch the FastAPI Web UI and live DBA dashboard."""
    settings = Settings()
    bind_port = port or settings.sim_port
    console.print(
        f"[bold cyan]Starting Pagila Workload Simulator Web UI[/bold cyan] on http://{host}:{bind_port}"
    )
    uvicorn.run("pagila_sim.web.app:app", host=host, port=bind_port, log_level="info")


@app.command()
def profiles() -> None:
    """List available YAML workload profiles."""
    settings = Settings()
    items = list_profiles(settings.sim_profiles_dir)
    if not items:
        console.print(f"[yellow]No YAML profiles found in {settings.sim_profiles_dir}[/yellow]")
        raise typer.Exit(code=1)

    table = Table(title=f"Profiles ({settings.sim_profiles_dir})")
    table.add_column("Name", style="bold cyan")
    table.add_column("Mode")
    table.add_column("Duration (s)", justify="right")
    table.add_column("Workers", justify="right")
    table.add_column("Think (ms)", justify="right")
    table.add_column("Dist")
    table.add_column("Description")

    for p in items:
        table.add_row(
            p.name,
            p.mode,
            str(p.duration_seconds),
            str(p.workers),
            str(p.think_time_ms),
            p.distribution,
            p.description,
        )
    console.print(table)


@app.command()
def run(
    profile: str = typer.Option("steady", "--profile", "-p", help="Profile name or YAML path."),
    label: str = typer.Option("", "--label", "-l", help="Optional label (e.g. 'baseline', 'after-idx')."),
    workers: int | None = typer.Option(None, "--workers", "-w", help="Override worker count."),
    duration: int | None = typer.Option(None, "--duration", "-d", help="Override duration in seconds (0 = manual stop)."),
    think_ms: int | None = typer.Option(None, "--think-ms", help="Override think time in ms."),
    distribution: Literal["skewed", "uniform"] | None = typer.Option(None, "--dist", help="Override skewed/uniform distribution."),
    export_json: Path | None = typer.Option(None, "--export-json", help="Write summary JSON report to path."),
    export_csv: Path | None = typer.Option(None, "--export-csv", help="Write per-op CSV report to path."),
) -> None:
    """Execute a repeatable headless workload run from the CLI."""
    settings = Settings()
    loaded = load_profile(profile, settings.sim_profiles_dir)
    if label:
        loaded.label = label
    if workers is not None:
        loaded.workers = workers
    if duration is not None:
        loaded.duration_seconds = duration
    if think_ms is not None:
        loaded.think_time_ms = think_ms
    if distribution is not None:
        loaded.distribution = distribution

    async def _execute() -> dict[str, Any] | None:
        pools = DatabasePools(settings.database_url, max_workers=settings.sim_max_workers)
        await pools.open()
        engine = WorkloadEngine(pools, settings)
        loop = asyncio.get_running_loop()

        def _handle_sig() -> None:
            asyncio.create_task(engine.stop(reason="stopped"))

        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, _handle_sig)
            except NotImplementedError:
                pass

        try:
            run_id = await engine.start(loaded)
            console.print(
                f"[green]Started run #{run_id}[/green] profile=[cyan]{loaded.name}[/cyan] "
                f"mode={loaded.mode} workers={loaded.workers} duration={loaded.duration_seconds}s"
            )
            with Live(_render_live_panel(engine.get_state()), console=console, refresh_per_second=2) as live:
                try:
                    summary = await engine.wait_until_idle(
                        on_tick=lambda st: live.update(_render_live_panel(st)),
                        poll_interval=0.5,
                    )
                except KeyboardInterrupt:
                    summary = await engine.stop(reason="stopped")
            return summary
        finally:
            if engine.status != "idle":
                await engine.stop(reason="stopped")
            await pools.close()

    try:
        summary = _run_async(_execute())
    except RuntimeError as exc:
        console.print(f"[bold red]Error:[/bold red] {exc}")
        raise typer.Exit(code=1)

    if summary:
        overall = summary.get("overall") or {}
        pg_delta = summary.get("pg_delta") or {}
        console.print(
            f"\n[bold green]Run #{summary.get('run_id')} finished ({summary.get('status')})[/bold green] "
            f"— TPS: [bold]{overall.get('tps')}[/bold], "
            f"p50/p95/p99: {_fmt_num(overall.get('p50_ms'))} / {_fmt_num(overall.get('p95_ms'))} / {_fmt_num(overall.get('p99_ms'))} ms, "
            f"Errors: {overall.get('errors', 0)}, "
            f"WAL: {_fmt_bytes(pg_delta.get('wal_bytes'))}, "
            f"Cache Hit: {_fmt_num(pg_delta.get('cache_hit_ratio'), '%')}"
        )
        recent_errors = summary.get("recent_errors") or []
        if recent_errors:
            console.print(
                f"[yellow]Latest Postgres error ({recent_errors[0]['sqlstate']}):[/yellow] "
                f"{recent_errors[0]['message']}"
            )
        _export_summary(summary, export_json=export_json, export_csv=export_csv)


@app.command()
def runs(limit: int = typer.Option(20, help="Maximum number of runs to show.")) -> None:
    """Show historical runs stored in workload_sim.runs."""
    settings = Settings()

    async def _fetch() -> list[dict[str, Any]]:
        pools = DatabasePools(settings.database_url, max_workers=2)
        await pools.open()
        try:
            async with pools.telemetry_pool.connection() as conn:
                if not await is_schema_initialized(conn):
                    raise RuntimeError("Schema 'workload_sim' is not initialized. Run 'pagila-sim init'.")
                return await list_runs(conn, limit=limit)
        finally:
            await pools.close()

    try:
        rows = _run_async(_fetch())
    except RuntimeError as exc:
        console.print(f"[bold red]{exc}[/bold red]")
        raise typer.Exit(code=1)

    table = Table(title="Workload Run History (workload_sim.runs)")
    table.add_column("ID", justify="right", style="bold cyan")
    table.add_column("Label")
    table.add_column("Profile")
    table.add_column("Status")
    table.add_column("Dur (s)", justify="right")
    table.add_column("Avg TPS", justify="right")
    table.add_column("p95 (ms)", justify="right")
    table.add_column("Errors", justify="right")
    table.add_column("WAL", justify="right")
    table.add_column("Rows (R/P)", justify="right")
    table.add_column("Data")

    for r in rows:
        delta = r.get("pg_delta_json") or {}
        data_state = "[dim]deleted[/dim]" if r.get("deleted_at") else "[green]kept[/green]"
        table.add_row(
            str(r["run_id"]),
            r.get("label") or "-",
            r.get("profile_name") or "-",
            r.get("status") or "-",
            _fmt_num(r.get("duration_seconds")),
            _fmt_num(r.get("avg_tps")),
            _fmt_num(r.get("p95_ms")),
            str(r.get("total_errors", 0)),
            _fmt_bytes(delta.get("wal_bytes")),
            f"{r.get('inserted_rentals', 0)}/{r.get('inserted_payments', 0)}",
            data_state,
        )
    console.print(table)


@app.command()
def compare(
    run_a: int = typer.Argument(..., help="Baseline run_id."),
    run_b: int = typer.Argument(..., help="Comparison run_id."),
) -> None:
    """Compare two historical runs side-by-side (TPS, latencies, WAL, cache hit)."""
    settings = Settings()

    async def _fetch() -> dict[str, Any]:
        pools = DatabasePools(settings.database_url, max_workers=2)
        await pools.open()
        try:
            async with pools.telemetry_pool.connection() as conn:
                return await compare_runs(conn, run_a, run_b)
        finally:
            await pools.close()

    try:
        comp = _run_async(_fetch())
    except ValueError as exc:
        console.print(f"[bold red]{exc}[/bold red]")
        raise typer.Exit(code=1)

    ra = comp["run_a"]
    rb = comp["run_b"]
    sd = comp["summary_diff"]

    title_a = f"Run #{ra['run_id']} ({ra.get('label') or ra.get('profile_name')})"
    title_b = f"Run #{rb['run_id']} ({rb.get('label') or rb.get('profile_name')})"

    summary_tbl = Table(title=f"Comparison: {title_a}  vs  {title_b}")
    summary_tbl.add_column("Metric", style="bold")
    summary_tbl.add_column(title_a, justify="right")
    summary_tbl.add_column(title_b, justify="right")
    summary_tbl.add_column("Delta", justify="right")

    summary_tbl.add_row("Avg TPS", _fmt_num(sd["avg_tps_a"]), _fmt_num(sd["avg_tps_b"]), _fmt_pct(sd["avg_tps_pct"], lower_is_better=False))
    summary_tbl.add_row("p50 Latency (ms)", _fmt_num(sd["p50_a_ms"]), _fmt_num(sd["p50_b_ms"]), _fmt_pct(sd["p50_pct"], lower_is_better=True))
    summary_tbl.add_row("p95 Latency (ms)", _fmt_num(sd["p95_a_ms"]), _fmt_num(sd["p95_b_ms"]), _fmt_pct(sd["p95_pct"], lower_is_better=True))
    summary_tbl.add_row("p99 Latency (ms)", _fmt_num(sd["p99_a_ms"]), _fmt_num(sd["p99_b_ms"]), _fmt_pct(sd["p99_pct"], lower_is_better=True))
    summary_tbl.add_row("WAL Generated", _fmt_bytes(sd["wal_bytes_a"]), _fmt_bytes(sd["wal_bytes_b"]), _fmt_pct(sd["wal_bytes_pct"], lower_is_better=True))
    if sd.get("wal_fpi_a") is not None or sd.get("wal_fpi_b") is not None:
        summary_tbl.add_row("WAL FPI", _fmt_num(sd.get("wal_fpi_a")), _fmt_num(sd.get("wal_fpi_b")), _fmt_pct(sd.get("wal_fpi_pct"), lower_is_better=True))
    if sd.get("wal_records_a") is not None or sd.get("wal_records_b") is not None:
        summary_tbl.add_row("WAL Records", _fmt_num(sd.get("wal_records_a")), _fmt_num(sd.get("wal_records_b")), _fmt_pct(sd.get("wal_records_pct"), lower_is_better=True))
    if sd.get("cluster_wal_bytes_a") is not None or sd.get("cluster_wal_bytes_b") is not None:
        summary_tbl.add_row("Cluster WAL", _fmt_bytes(sd.get("cluster_wal_bytes_a")), _fmt_bytes(sd.get("cluster_wal_bytes_b")), _fmt_pct(sd.get("cluster_wal_bytes_pct"), lower_is_better=True))
    summary_tbl.add_row("Cache Hit Ratio", _fmt_num(sd["cache_hit_ratio_a"], "%"), _fmt_num(sd["cache_hit_ratio_b"], "%"), "-")
    console.print(summary_tbl)

    op_tbl = Table(title="Per-Operation p95 Latency")
    op_tbl.add_column("Operation", style="cyan")
    op_tbl.add_column(f"p95 #{run_a} (ms)", justify="right")
    op_tbl.add_column(f"p95 #{run_b} (ms)", justify="right")
    op_tbl.add_column("Delta", justify="right")

    for op in comp["operation_diffs"]:
        op_tbl.add_row(
            op["operation"],
            _fmt_num(op["p95_a_ms"]),
            _fmt_num(op["p95_b_ms"]),
            _fmt_pct(op["p95_pct"], lower_is_better=True),
        )
    console.print(op_tbl)


@app.command("delete-run")
def delete_run(
    run_id: int = typer.Argument(..., help="Run ID whose synthetic payment & rental rows should be deleted."),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation prompt."),
) -> None:
    """Delete public.payment and public.rental rows created by a specific run (keeps run stats)."""
    if not yes:
        typer.confirm(
            f"Delete synthetic payment and rental rows created by run #{run_id}?",
            abort=True,
        )

    settings = Settings()

    async def _delete() -> dict[str, int]:
        pools = DatabasePools(settings.database_url, max_workers=2)
        await pools.open()
        try:
            async with pools.telemetry_pool.connection() as conn:
                return await delete_run_data(conn, run_id)
        finally:
            await pools.close()

    res = _run_async(_delete())
    console.print(
        f"[green]Deleted synthetic data for run #{run_id}:[/green] "
        f"{res['deleted_payments']:,} payments, {res['deleted_rentals']:,} rentals. "
        f"(Historical run metrics kept in workload_sim.runs.)"
    )


def _render_etl_panel(st: dict[str, Any]) -> Panel:
    tbl = Table(expand=True, show_header=False)
    tbl.add_column("Metric", style="bold cyan")
    tbl.add_column("Value")
    tbl.add_row("Batch / Source", f"#{st.get('batch_id')} ({st.get('source')}) | Years: {st.get('year_from')}-{st.get('year_to')}")
    tbl.add_row("Status", str(st.get("status", "idle")).upper())
    tbl.add_row("Phase 1 — Staged", f"{st.get('staged_count', 0):,} / {st.get('requested_count', 0):,} ({st.get('stage_seconds', 0):.2f}s, {st.get('stage_rate', 0):.1f} films/s)")
    tbl.add_row(
        "Phase 2 — Loaded",
        f"{st.get('loaded_films', 0):,} films | {st.get('loaded_actors', 0):,} actors | "
        f"{st.get('loaded_inventory', 0):,} inventory ({st.get('load_seconds', 0):.2f}s, {st.get('load_rate', 0):.1f} films/s)",
    )
    tbl.add_row("Load WAL Generated", _fmt_bytes(st.get("load_wal_bytes")))
    if st.get("error_message"):
        tbl.add_row("Error", f"[red]{st['error_message']}[/red]")
    return Panel(tbl, title="[bold]pagila-sim Catalog ETL[/bold]", border_style="green")


@app.command("catalog-import")
def catalog_import(
    count: int = typer.Option(50, "--count", "-n", min=1, max=5000, help="Number of real films to fetch."),
    year_from: int = typer.Option(2020, "--year-from", min=1901, max=2155, help="Minimum release year."),
    year_to: int = typer.Option(2026, "--year-to", min=1901, max=2155, help="Maximum release year."),
    source: Literal["tmdb", "wikidata"] = typer.Option("tmdb", "--source", "-s", help="Metadata source: tmdb or wikidata."),
    actors: int = typer.Option(8, "--actors", min=1, max=30, help="Max actors per film."),
    copies: int = typer.Option(2, "--copies", min=1, max=20, help="Inventory copies per store."),
    workers: int = typer.Option(4, "--workers", "-w", min=1, max=16, help="Parallel Postgres load workers."),
    stage_only: bool = typer.Option(False, "--stage-only", help="Only fetch into workload_sim.catalog_staging without loading public.*."),
) -> None:
    """Fetch real movies & actors by year range into staging, then fast-load into Pagila."""
    settings = Settings()
    req = CatalogImportRequest(
        source=source,
        count=count,
        year_from=year_from,
        year_to=year_to,
        max_actors_per_film=actors,
        copies_per_store=copies,
        load_workers=workers,
        auto_load=not stage_only,
    )

    async def _run() -> dict[str, Any]:
        pools = DatabasePools(settings.database_url, max_workers=2)
        await pools.open()
        etl = CatalogETLManager(pools, settings)
        try:
            batch_id = await etl.start_import(req)
            console.print(
                f"[green]Started catalog batch #{batch_id}[/green] source=[cyan]{source}[/cyan] "
                f"count={count} years={year_from}-{year_to} auto_load={not stage_only}"
            )
            with Live(_render_etl_panel(etl.get_state()), console=console, refresh_per_second=2) as live:
                return await etl.wait_until_done(on_tick=lambda s: live.update(_render_etl_panel(s)))
        finally:
            await etl.shutdown()
            await pools.close()

    try:
        final_state = _run_async(_run())
    except RuntimeError as exc:
        console.print(f"[bold red]Error:[/bold red] {exc}")
        raise typer.Exit(code=1)

    if final_state.get("status") == "failed":
        console.print(f"[bold red]Catalog ETL failed:[/bold red] {final_state.get('error_message')}")
        raise typer.Exit(code=1)
    if final_state.get("hit_api_limit"):
        console.print("[yellow]Note:[/yellow] API result limit reached for the selected year range.")


@app.command("catalog-load")
def catalog_load(
    batch_id: int | None = typer.Option(None, "--batch-id", help="Optional batch_id to promote (default: all pending staged rows)."),
    workers: int = typer.Option(4, "--workers", "-w", min=1, max=16, help="Parallel Postgres load workers."),
) -> None:
    """Promote pending staged movies from workload_sim.catalog_staging into public.*."""
    settings = Settings()
    req = CatalogLoadRequest(batch_id=batch_id, load_workers=workers)

    async def _run() -> dict[str, Any]:
        pools = DatabasePools(settings.database_url, max_workers=2)
        await pools.open()
        etl = CatalogETLManager(pools, settings)
        try:
            await etl.start_load(req)
            with Live(_render_etl_panel(etl.get_state()), console=console, refresh_per_second=2) as live:
                return await etl.wait_until_done(on_tick=lambda s: live.update(_render_etl_panel(s)))
        finally:
            await etl.shutdown()
            await pools.close()

    try:
        final_state = _run_async(_run())
    except RuntimeError as exc:
        console.print(f"[bold red]Error:[/bold red] {exc}")
        raise typer.Exit(code=1)

    if final_state.get("status") == "failed":
        console.print(f"[bold red]Catalog load failed:[/bold red] {final_state.get('error_message')}")
        raise typer.Exit(code=1)


@app.command("catalog-batches")
def catalog_batches(limit: int = typer.Option(20, help="Maximum number of batches to show.")) -> None:
    """List real-movie import batches stored in workload_sim.catalog_batches."""
    settings = Settings()

    async def _fetch() -> list[dict[str, Any]]:
        pools = DatabasePools(settings.database_url, max_workers=2)
        await pools.open()
        try:
            async with pools.telemetry_pool.connection() as conn:
                if not await is_catalog_schema_initialized(conn):
                    raise RuntimeError("Catalog ETL tables missing. Run 'pagila-sim init'.")
                return await list_catalog_batches(conn, limit=limit)
        finally:
            await pools.close()

    try:
        rows = _run_async(_fetch())
    except RuntimeError as exc:
        console.print(f"[bold red]{exc}[/bold red]")
        raise typer.Exit(code=1)

    table = Table(title="Catalog ETL Batch History (workload_sim.catalog_batches)")
    table.add_column("ID", justify="right", style="bold cyan")
    table.add_column("Source")
    table.add_column("Years")
    table.add_column("Status")
    table.add_column("Req/Staged", justify="right")
    table.add_column("Films/Actors/Inv", justify="right")
    table.add_column("Stage (s)", justify="right")
    table.add_column("Load (s)", justify="right")
    table.add_column("WAL", justify="right")
    table.add_column("Data")

    for b in rows:
        data_state = "[dim]deleted[/dim]" if b.get("deleted_at") else "[green]kept[/green]"
        table.add_row(
            str(b["batch_id"]),
            b.get("source") or "-",
            f"{b.get('year_from')}-{b.get('year_to')}",
            b.get("status") or "-",
            f"{b.get('requested_count', 0)}/{b.get('staged_count', 0)}",
            f"{b.get('loaded_films', 0)}/{b.get('loaded_actors', 0)}/{b.get('loaded_inventory', 0)}",
            _fmt_num(b.get("stage_seconds")),
            _fmt_num(b.get("load_seconds")),
            _fmt_bytes(b.get("load_wal_bytes")),
            data_state,
        )
    console.print(table)


@app.command("delete-batch")
def delete_batch(
    batch_id: int = typer.Argument(..., help="Batch ID whose imported films, inventory, and exclusive actors should be deleted."),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation prompt."),
) -> None:
    """Delete public.* rows imported by a specific catalog batch in FK-safe order."""
    if not yes:
        typer.confirm(
            f"Delete films, inventory, links, and exclusive actors from catalog batch #{batch_id}?",
            abort=True,
        )

    settings = Settings()

    async def _delete() -> dict[str, int]:
        pools = DatabasePools(settings.database_url, max_workers=2)
        await pools.open()
        try:
            async with pools.telemetry_pool.connection() as conn:
                return await delete_catalog_batch_data(conn, batch_id)
        finally:
            await pools.close()

    res = _run_async(_delete())
    console.print(
        f"[green]Deleted catalog batch #{batch_id}:[/green] "
        f"{res['deleted_films']:,} films, {res['deleted_actors']:,} actors, "
        f"{res['deleted_inventory']:,} inventory, {res['deleted_rentals']:,} rentals, "
        f"{res['deleted_payments']:,} payments."
    )
