# Pagila Workload Simulator (`pagila-sim`)

A PostgreSQL 18 OLTP workload simulator and DBA performance tuning lab built for **Pagila** (`pg-lab-db`).

## Key Features

- **5 Core Pagila OLTP Flows** tailored to PostgreSQL 18 Pagila (`uuidv7()`, `film.length_hours` `VIRTUAL` generated column, range-partitioned `payment`):
  - `browse_films` — full-text (`film.fulltext`), category, and actor joins
  - `check_inventory` — per-store copy and open-rental availability
  - `checkout` — atomic `INSERT INTO rental` + `INSERT INTO payment` using real `clock_timestamp()` (**no auto-DDL**: missing `payment` partitions fail fast as a DBA exercise)
  - `return_rental` — `SELECT ... FOR UPDATE SKIP LOCKED` + `UPDATE rental SET return_date = clock_timestamp()`
  - `update_customer` — `UPDATE customer` (exercises HOT updates and dead-tuple churn)
- **Realistic Access Patterns**: Zipfian (**skewed**) hotspot distribution by default, toggleable to **uniform** in YAML profiles or live in the Web UI.
- **Load Shaping & Live Dashboard Controls**:
  - YAML presets in [`profiles/`](profiles/): `steady.yaml`, `ramp_up.yaml`, `spike.yaml`
  - Lightweight **FastAPI Web UI** (over SSH tunnel) to start/stop/pause runs, scale workers live, adjust think-time & operation weights, trigger spikes, and view real-time TPS/latency/WAL charts.
  - **CLI Runner** (`pagila-sim run`, `runs`, `compare`, `delete-run`) with JSON/CSV export.
- **Isolated `workload_sim` Schema**:
  - Created explicitly via `pagila-sim init` or the **Initialize / Upgrade workload_sim** button in the UI.
  - Keeps simulated data committed in `public` like production, while recording run history, before/after Postgres snapshots, and exact inserted `rental_id` / `(payment_id, payment_date)` artifacts (batch-loaded via `COPY` off the OLTP hot path) for run-to-run comparison and selective per-run cleanup.
- **Separate Real-Movie & Actor Catalog ETL Workload**:
  - Independent two-phase pipeline running on its own `pagila-sim:catalog` pool alongside or separate from the main OLTP workload.
  - **Phase 1 (Stage)**: Concurrently fetches real movies & casts by configurable **count** and **release-year range** from **TMDB API** (`TMDB_API_KEY` in `.env`, supporting v3 API key or v4 Bearer token) or keyless **Wikidata SPARQL**, deduplicates against `public.film`, and bulk-loads into `workload_sim.catalog_staging` via `COPY`.
  - **Phase 2 (Fast Production Load)**: Deduplicates & bulk-inserts new actors once into `public.actor`, then uses parallel workers to insert into `public.film`, `public.film_actor`, `public.film_category`, and `public.inventory` (mapping genres/languages to existing lookup tables, computing `fulltext`, and omitting PG 18's virtual `length_hours`). Tracks batch timings, WAL bytes, and exact created IDs for safe one-click batch deletion.
- **Full DBA Telemetry**: `pg_stat_database` cache hit ratio, `pg_stat_activity` active/lock-waiting sessions, WAL bytes generated (`pg_current_wal_lsn()`), `pg_stat_user_tables` live/dead tuples & autovacuum, and `pg_stat_statements` top SQL queries (when enabled).

---

## Quick Start on Oracle Cloud (Docker alongside `pg-lab-db`)

1. **Find `pg-lab-db`'s Docker network name** on your Ubuntu server:
   ```bash
   docker inspect pg-lab-db --format '{{json .NetworkSettings.Networks}}'
   ```
2. **Copy this project to the server** (e.g. `~/pagila-sim`) and create `.env`:
   ```bash
   cp .env.example .env
   nano .env
   ```
   Set `DATABASE_URL` (e.g. `postgresql://postgres:<password>@pg-lab-db:5432/pagila`), `PG_LAB_NETWORK` (from step 1), and `SIM_PORT` (default `8080`).
3. **Build and launch the Web UI container** (bound to `127.0.0.1:8080` on the server):
   ```bash
   docker compose up -d --build
   ```
4. **Open an SSH tunnel from Windows** (alongside or inside your existing pgAdmin tunnel):
   ```powershell
   ssh -L 8080:127.0.0.1:8080 ubuntu@<your-oracle-vm-ip>
   ```
   Then open `http://127.0.0.1:8080` in your browser and click **Initialize workload_sim** (or run `docker compose exec pagila-sim pagila-sim init`).

---

## DBA Exercise: Creating the Current `payment` Partition

Because `checkout` inserts with real `clock_timestamp()` and performs **no auto-DDL**, you will see PostgreSQL error `23514` (`no partition of relation "payment" found for row`) until you create a partition covering the current month in `pagila`, for example:

```sql
CREATE TABLE public.payment_p2026_12 PARTITION OF public.payment
    FOR VALUES FROM ('2026-12-01 00:00:00+00') TO ('2027-01-01 00:00:00+00');
```

Once created, `checkout` transactions immediately start succeeding and the new partition appears in the dashboard's **Payment Partitions** panel.

---

## CLI Usage

Run commands inside the container with `docker compose exec pagila-sim pagila-sim ...` (or locally in a Python venv):

```bash
# Initialize workload_sim schema
pagila-sim init

# List YAML load profiles
pagila-sim profiles

# Run a repeatable benchmark and export JSON/CSV reports
pagila-sim run --profile steady --label baseline --workers 12 --duration 60 \
  --export-json exports/baseline.json --export-csv exports/baseline.csv

# View saved run history
pagila-sim runs

# Compare two runs side-by-side (e.g. before vs after adding an index)
pagila-sim compare 1 2

# Delete public.payment and public.rental rows inserted by a specific run
pagila-sim delete-run 1

# Fetch real movies & actors by release-year range and fast-load into Pagila
# (uses TMDB_API_KEY from .env, or --source wikidata without an API key)
pagila-sim catalog-import --count 50 --year-from 2020 --year-to 2026 --source tmdb

# Stage only (without promoting to public.* yet), then promote later
pagila-sim catalog-import --count 50 --year-from 2020 --year-to 2026 --source wikidata --stage-only
pagila-sim catalog-load --workers 4

# View catalog import batches and safely delete a batch (respecting FKs)
pagila-sim catalog-batches
pagila-sim delete-batch 1
```
