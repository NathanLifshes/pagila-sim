const state = {
  activeScreen: "oltpScreen",
  profiles: [],
  runs: [],
  catalogBatches: [],
  catalogStatus: "idle",
  engineStatus: "idle",
  ws: null,
  catalogWs: null,
  tpsChart: null,
  latencyChart: null,
  etlThroughputChart: null,
  etlPgImpactChart: null,
  liveControlsDirty: false,
  pendingStagedCount: 0,
  tmdbConfigured: false,
};

const $ = (id) => document.getElementById(id);

function fmtNum(val, digits = 2) {
  if (val === null || val === undefined || Number.isNaN(val)) return "-";
  return Number(val).toFixed(digits);
}

function fmtInt(val) {
  if (val === null || val === undefined) return "0";
  return Number(val).toLocaleString();
}

function fmtBytes(bytes) {
  if (bytes === null || bytes === undefined) return "-";
  let val = Number(bytes);
  const units = ["B", "KB", "MB", "GB", "TB"];
  let i = 0;
  while (Math.abs(val) >= 1024 && i < units.length - 1) {
    val /= 1024;
    i++;
  }
  return `${val.toFixed(i === 0 ? 0 : 1)} ${units[i]}`;
}

function escapeHtml(text) {
  return String(text ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;");
}

function showBanner(msg, isInfo = false) {
  const el = $("alertBanner");
  if (!msg) {
    el.classList.add("hidden");
    return;
  }
  el.textContent = msg;
  el.classList.toggle("info", isInfo);
  el.classList.remove("hidden");
}

function renderStatusBadge(status) {
  const s = String(status || "idle").toLowerCase();
  return `<span class="status-badge ${escapeHtml(s)}">${escapeHtml(s)}</span>`;
}

function fmtPctSpan(pct, lowerIsBetter) {
  if (pct === null || pct === undefined) return "-";
  const good = lowerIsBetter ? pct < 0 : pct > 0;
  const cls = pct === 0 ? "" : good ? "delta-good" : "delta-bad";
  const sign = pct > 0 ? "+" : "";
  return `<span class="${cls}">${sign}${Number(pct).toFixed(1)}%</span>`;
}

async function apiFetch(url, options = {}) {
  const res = await fetch(url, {
    headers: { "Content-Type": "application/json" },
    ...options,
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    throw new Error(data.detail || `Request failed (${res.status})`);
  }
  return data;
}

/* --------------------------------------------------------------------------
 * Dual-Screen Router (/  <->  /catalog)
 * -------------------------------------------------------------------------- */
function switchScreen(screenId, pushUrl = true) {
  const target = screenId === "catalogScreen" ? "catalogScreen" : "oltpScreen";
  state.activeScreen = target;

  $("oltpScreen").classList.toggle("hidden", target !== "oltpScreen");
  $("oltpScreen").classList.toggle("active", target === "oltpScreen");
  $("catalogScreen").classList.toggle("hidden", target !== "catalogScreen");
  $("catalogScreen").classList.toggle("active", target === "catalogScreen");

  $("navOltpBtn").classList.toggle("active", target === "oltpScreen");
  $("navCatalogBtn").classList.toggle("active", target === "catalogScreen");

  if (pushUrl) {
    const nextPath = target === "catalogScreen" ? "/catalog" : "/";
    if (window.location.pathname !== nextPath) {
      window.history.pushState({ screen: target }, "", nextPath);
    }
  }

  document.title =
    target === "catalogScreen"
      ? "Catalog ETL — Pagila Workload Simulator"
      : "Renting OLTP — Pagila Workload Simulator";

  // Resize Chart.js canvases after un-hiding their container
  requestAnimationFrame(() => {
    if (target === "oltpScreen") {
      if (state.tpsChart) state.tpsChart.resize();
      if (state.latencyChart) state.latencyChart.resize();
    } else {
      if (state.etlThroughputChart) state.etlThroughputChart.resize();
      if (state.etlPgImpactChart) state.etlPgImpactChart.resize();
    }
  });

  if (target === "catalogScreen") {
    loadCatalogBatches();
    apiFetch("/api/catalog/status")
      .then((d) => renderCatalogState(d.etl, d.pending_staged_count, d.tmdb_configured))
      .catch(() => {});
  }
}

/* --------------------------------------------------------------------------
 * Chart.js Setup (shared dark DBA theme)
 * -------------------------------------------------------------------------- */
function buildChartOptions(y1Color) {
  return {
    responsive: true,
    maintainAspectRatio: false,
    animation: false,
    interaction: { mode: "index", intersect: false },
    plugins: {
      legend: {
        labels: {
          color: "#cbd5e1",
          boxWidth: 10,
          boxHeight: 10,
          usePointStyle: true,
          pointStyle: "circle",
          padding: 14,
          font: { size: 11, family: '"Inter", system-ui, sans-serif' },
        },
      },
      tooltip: {
        backgroundColor: "rgba(15, 23, 42, 0.95)",
        titleColor: "#f8fafc",
        bodyColor: "#cbd5e1",
        borderColor: "rgba(148, 163, 184, 0.25)",
        borderWidth: 1,
        padding: 10,
        cornerRadius: 8,
        titleFont: { family: '"JetBrains Mono", monospace', size: 11 },
        bodyFont: { family: '"JetBrains Mono", monospace', size: 11 },
      },
    },
    scales: {
      x: {
        ticks: { color: "#8ea0b8", maxTicksLimit: 8, font: { size: 10.5, family: '"JetBrains Mono", monospace' } },
        grid: { color: "rgba(148, 163, 184, 0.06)" },
        border: { color: "rgba(148, 163, 184, 0.14)" },
      },
      y: {
        ticks: { color: "#8ea0b8", font: { size: 10.5, family: '"JetBrains Mono", monospace' } },
        grid: { color: "rgba(148, 163, 184, 0.09)" },
        border: { display: false },
        beginAtZero: true,
      },
      y1: {
        position: "right",
        ticks: { color: y1Color, font: { size: 10.5, family: '"JetBrains Mono", monospace' } },
        grid: { drawOnChartArea: false },
        border: { display: false },
        beginAtZero: true,
      },
    },
  };
}

function initCharts() {
  if (typeof Chart === "undefined") return;

  state.tpsChart = new Chart($("tpsChart"), {
    type: "line",
    data: {
      labels: [],
      datasets: [
        {
          label: "Live TPS",
          data: [],
          borderColor: "#22c55e",
          backgroundColor: "rgba(34, 197, 94, 0.10)",
          borderWidth: 2,
          fill: true,
          tension: 0.28,
          pointRadius: 0,
          pointHoverRadius: 3,
        },
        {
          label: "Workers",
          data: [],
          borderColor: "#38bdf8",
          borderWidth: 2,
          borderDash: [4, 4],
          tension: 0.2,
          pointRadius: 0,
          pointHoverRadius: 3,
          yAxisID: "y1",
        },
      ],
    },
    options: buildChartOptions("#38bdf8"),
  });

  state.latencyChart = new Chart($("latencyChart"), {
    type: "line",
    data: {
      labels: [],
      datasets: [
        {
          label: "p50 (ms)",
          data: [],
          borderColor: "#38bdf8",
          backgroundColor: "rgba(56, 189, 248, 0.08)",
          borderWidth: 2,
          fill: true,
          tension: 0.28,
          pointRadius: 0,
          pointHoverRadius: 3,
        },
        {
          label: "p95 (ms)",
          data: [],
          borderColor: "#f59e0b",
          backgroundColor: "rgba(245, 158, 11, 0.08)",
          borderWidth: 2,
          fill: true,
          tension: 0.28,
          pointRadius: 0,
          pointHoverRadius: 3,
        },
        {
          label: "p99 (ms)",
          data: [],
          borderColor: "#ef4444",
          borderWidth: 2,
          tension: 0.28,
          pointRadius: 0,
          pointHoverRadius: 3,
        },
        {
          label: "WAL KB/s",
          data: [],
          borderColor: "#a855f7",
          borderWidth: 2,
          borderDash: [4, 4],
          tension: 0.28,
          pointRadius: 0,
          pointHoverRadius: 3,
          yAxisID: "y1",
        },
      ],
    },
    options: buildChartOptions("#c084fc"),
  });

  initCatalogCharts();
}

function initCatalogCharts() {
  if (typeof Chart === "undefined") return;

  state.etlThroughputChart = new Chart($("etlThroughputChart"), {
    type: "line",
    data: {
      labels: [],
      datasets: [
        {
          label: "Stage (films/s)",
          data: [],
          borderColor: "#38bdf8",
          backgroundColor: "rgba(56, 189, 248, 0.10)",
          borderWidth: 2,
          fill: true,
          tension: 0.28,
          pointRadius: 0,
          pointHoverRadius: 3,
        },
        {
          label: "Load (films/s)",
          data: [],
          borderColor: "#22c55e",
          backgroundColor: "rgba(34, 197, 94, 0.10)",
          borderWidth: 2,
          fill: true,
          tension: 0.28,
          pointRadius: 0,
          pointHoverRadius: 3,
        },
        {
          label: "Total Rows/s",
          data: [],
          borderColor: "#f59e0b",
          borderWidth: 2,
          borderDash: [4, 4],
          tension: 0.28,
          pointRadius: 0,
          pointHoverRadius: 3,
          yAxisID: "y1",
        },
      ],
    },
    options: buildChartOptions("#fbbf24"),
  });

  state.etlPgImpactChart = new Chart($("etlPgImpactChart"), {
    type: "line",
    data: {
      labels: [],
      datasets: [
        {
          label: "WAL (KB/s)",
          data: [],
          borderColor: "#a855f7",
          backgroundColor: "rgba(168, 85, 247, 0.12)",
          borderWidth: 2,
          fill: true,
          tension: 0.28,
          pointRadius: 0,
          pointHoverRadius: 3,
        },
        {
          label: "Catalog Workers",
          data: [],
          borderColor: "#38bdf8",
          borderWidth: 2,
          borderDash: [4, 4],
          stepped: true,
          pointRadius: 0,
          pointHoverRadius: 3,
          yAxisID: "y1",
        },
      ],
    },
    options: buildChartOptions("#38bdf8"),
  });
}

function updateCharts(series) {
  if (!state.tpsChart || !state.latencyChart || !Array.isArray(series)) return;
  const labels = series.map((p) => `${Math.round(p.elapsed_s)}s`);

  state.tpsChart.data.labels = labels;
  state.tpsChart.data.datasets[0].data = series.map((p) => p.tps);
  state.tpsChart.data.datasets[1].data = series.map((p) => p.workers);
  state.tpsChart.update("none");

  state.latencyChart.data.labels = labels;
  state.latencyChart.data.datasets[0].data = series.map((p) => p.p50_ms);
  state.latencyChart.data.datasets[1].data = series.map((p) => p.p95_ms);
  state.latencyChart.data.datasets[2].data = series.map((p) => p.p99_ms);
  state.latencyChart.data.datasets[3].data = series.map((p) => p.wal_kb_s);
  state.latencyChart.update("none");
}

function updateCatalogCharts(series) {
  if (!state.etlThroughputChart || !state.etlPgImpactChart || !Array.isArray(series)) return;
  const labels = series.map((p) => `${Math.round(p.elapsed_s)}s`);

  state.etlThroughputChart.data.labels = labels;
  state.etlThroughputChart.data.datasets[0].data = series.map((p) => p.stage_films_s);
  state.etlThroughputChart.data.datasets[1].data = series.map((p) => p.load_films_s);
  state.etlThroughputChart.data.datasets[2].data = series.map((p) => p.rows_per_sec);
  state.etlThroughputChart.update("none");

  state.etlPgImpactChart.data.labels = labels;
  state.etlPgImpactChart.data.datasets[0].data = series.map((p) => p.wal_kb_s);
  state.etlPgImpactChart.data.datasets[1].data = series.map((p) => p.catalog_workers);
  state.etlPgImpactChart.update("none");
}

/* --------------------------------------------------------------------------
 * Screen 1: Renting OLTP Controls & Rendering
 * -------------------------------------------------------------------------- */
function populateProfileForm(profileName) {
  const p = state.profiles.find((item) => item.name === profileName);
  if (!p) return;
  $("startWorkers").value = p.workers;
  $("startDuration").value = p.duration_seconds;
  $("startThinkMs").value = p.think_time_ms;
  $("startDistribution").value = p.distribution;
  syncWeightInputs(p.weights);
}

function readWeightInputs() {
  return {
    browse_films: Number($("w_browse_films").value || 0),
    check_inventory: Number($("w_check_inventory").value || 0),
    checkout: Number($("w_checkout").value || 0),
    return_rental: Number($("w_return_rental").value || 0),
    update_customer: Number($("w_update_customer").value || 0),
  };
}

function updateWeightsTotal() {
  const el = $("weightsTotal");
  if (!el) return;
  const w = readWeightInputs();
  const total =
    w.browse_films +
    w.check_inventory +
    w.checkout +
    w.return_rental +
    w.update_customer;
  el.textContent = `Total: ${total}`;
}

function syncWeightInputs(weights) {
  if (!weights) return;
  for (const key of ["browse_films", "check_inventory", "checkout", "return_rental", "update_customer"]) {
    const el = $(`w_${key}`);
    if (el && weights[key] !== undefined) el.value = weights[key];
  }
  updateWeightsTotal();
}

function renderEngineState(engine) {
  if (!engine) return;
  const prevStatus = state.engineStatus;
  state.engineStatus = engine.status;

  const statusEl = $("engineStatus");
  statusEl.textContent = engine.status.toUpperCase();
  statusEl.className = `pill pill-${engine.status === "running" ? "running" : engine.status === "paused" ? "paused" : "idle"}`;

  const spikeNote = engine.spike_remaining_seconds > 0 ? ` | spike ${engine.spike_remaining_seconds}s` : "";
  $("phaseBadge").textContent = `Phase: ${engine.current_phase || "idle"}${spikeNote}`;

  const active = engine.status === "running" || engine.status === "paused";
  $("startBtn").disabled = active;
  $("stopBtn").disabled = !active;
  $("pauseBtn").disabled = !active;
  $("pauseBtn").textContent = engine.status === "paused" ? "Resume" : "Pause";
  $("applyLiveBtn").disabled = !active;
  $("spikeBtn").disabled = !active;

  const ctrl = engine.controls || {};
  if (active && !state.liveControlsDirty) {
    $("liveWorkers").value = ctrl.target_workers || 1;
    $("liveWorkersVal").textContent = ctrl.target_workers || 1;
    $("liveThink").value = ctrl.think_time_ms || 0;
    $("liveThinkVal").textContent = ctrl.think_time_ms || 0;
    $("liveDistribution").value = ctrl.distribution || "skewed";
    syncWeightInputs(ctrl.weights);
  }

  const metrics = engine.metrics || {};
  const win = metrics.window || {};
  const overall = metrics.overall || {};
  const artifacts = engine.artifacts || {};
  const pgLatest = engine.pg_latest || {};
  const pgDelta = engine.pg_delta || {};
  const act = pgLatest.activity || {};

  $("kpiTps").textContent = fmtNum(win.tps ?? overall.tps ?? 0, 1);
  $("kpiTotalOps").textContent = `Total: ${fmtInt(overall.count || 0)} ops`;
  $("kpiLatency").textContent = `${fmtNum(win.p50_ms, 1)} / ${fmtNum(win.p95_ms, 1)} / ${fmtNum(win.p99_ms, 1)} ms`;
  $("kpiElapsed").textContent = `Elapsed: ${metrics.elapsed_seconds || 0}s${engine.run_id ? ` (Run #${engine.run_id})` : ""}`;
  $("kpiWorkers").textContent = `${ctrl.active_workers ?? 0} / ${ctrl.target_workers ?? 0}`;
  $("kpiSessions").textContent = `PG active: ${act.active ?? 0} | lock waits: ${act.lock_waiting ?? 0}`;
  $("kpiWal").textContent = fmtBytes(pgDelta.wal_bytes ?? 0);
  const walParts = [`${fmtNum((engine.wal_bytes_per_sec || 0) / 1024, 1)} KB/s`];
  if (pgDelta.wal_fpi !== null && pgDelta.wal_fpi !== undefined) {
    walParts.push(`FPI: ${fmtInt(pgDelta.wal_fpi)}`);
  }
  if (
    pgDelta.wal_source === "backend" &&
    pgDelta.cluster_wal_bytes !== null &&
    pgDelta.cluster_wal_bytes !== undefined
  ) {
    walParts.push(`Cluster: ${fmtBytes(pgDelta.cluster_wal_bytes)}`);
  }
  $("kpiWalRate").textContent = walParts.join(" | ");

  const cacheHit = pgDelta.cache_hit_ratio ?? (pgLatest.database || {}).cache_hit_ratio;
  $("kpiCacheHit").textContent = cacheHit !== null && cacheHit !== undefined ? `${fmtNum(cacheHit, 2)}%` : "-";
  $("kpiBlksRead").textContent = `Disk reads: ${fmtInt(pgDelta.blks_read ?? 0)} blks`;
  $("kpiErrors").textContent = fmtInt(overall.errors || 0);
  $("kpiInserted").textContent = `Rentals: ${fmtInt(artifacts.inserted_rentals)} | Payments: ${fmtInt(artifacts.inserted_payments)}`;

  const ops = metrics.operations || {};
  const opKeys = Object.keys(ops);
  const opsBody = $("opsTableBody");
  if (opKeys.length > 0) {
    opsBody.innerHTML = opKeys
      .map((name) => {
        const s = ops[name];
        const errCls = s.errors > 0 ? "delta-bad" : "";
        return `<tr>
          <td><code>${name}</code></td>
          <td class="num">${fmtInt(s.count)}</td>
          <td class="num ${errCls}">${fmtInt(s.errors)}</td>
          <td class="num">${fmtNum(s.avg_ms)}</td>
          <td class="num">${fmtNum(s.p50_ms)}</td>
          <td class="num">${fmtNum(s.p95_ms)}</td>
          <td class="num">${fmtNum(s.p99_ms)}</td>
          <td class="num">${fmtNum(s.max_ms)}</td>
        </tr>`;
      })
      .join("");
  }

  const errs = metrics.recent_errors || [];
  const errEl = $("errorsFeed");
  if (errs.length === 0) {
    errEl.innerHTML = `<div class="empty">No errors recorded.</div>`;
  } else {
    errEl.innerHTML = errs
      .map(
        (e) => `<div class="error-item">
          <div class="error-meta">[${e.sqlstate}] ${e.operation} (x${e.occurrences})</div>
          <div>${escapeHtml(e.message)}</div>
        </div>`
      )
      .join("");
  }

  const parts = pgLatest.payment_partitions || [];
  const partEl = $("partitionsList");
  if (parts.length > 0) {
    partEl.innerHTML = parts
      .map(
        (p) => `<div class="partition-item">
          <div class="partition-name">${escapeHtml(p.partition_name)} (${escapeHtml(p.total_size)})</div>
          <div>${escapeHtml(p.bound_expr)}</div>
        </div>`
      )
      .join("");
  } else {
    partEl.innerHTML = `<div class="empty">No payment partitions found.</div>`;
  }

  const tbls = (pgDelta.tables && pgDelta.tables.length > 0) ? pgDelta.tables : (pgLatest.tables || []);
  const pgBody = $("pgTablesBody");
  if (tbls.length > 0) {
    pgBody.innerHTML = tbls
      .map(
        (t) => `<tr>
          <td><code>${escapeHtml(t.table_name)}</code></td>
          <td class="num">${fmtInt(t.seq_scan)}</td>
          <td class="num">${fmtInt(t.idx_scan)}</td>
          <td class="num">${fmtInt(t.n_tup_ins)}</td>
          <td class="num">${fmtInt(t.n_tup_upd)}</td>
          <td class="num">${fmtInt(t.n_tup_hot_upd)}</td>
          <td class="num">${fmtInt(t.n_live_tup)}</td>
          <td class="num">${fmtInt(t.n_dead_tup)}</td>
          <td class="num">${fmtInt(t.autovacuum_count)}</td>
        </tr>`
      )
      .join("");
  }

  const pgss = pgLatest.pg_stat_statements || {};
  $("pgssHint").textContent = pgss.hint || "";
  const pgssBody = $("pgssBody");
  if (pgss.available && pgss.top_queries && pgss.top_queries.length > 0) {
    pgssBody.innerHTML = pgss.top_queries
      .map(
        (q) => `<tr>
          <td class="num">${fmtInt(q.calls)}</td>
          <td class="num">${fmtNum(q.total_exec_ms, 1)}</td>
          <td class="num">${fmtNum(q.mean_exec_ms, 2)}</td>
          <td class="num">${fmtInt(q.rows)}</td>
          <td class="num">${fmtInt(q.shared_blks_hit)} / ${fmtInt(q.shared_blks_read)}</td>
          <td class="sql-cell">${escapeHtml(q.query)}</td>
        </tr>`
      )
      .join("");
  } else {
    pgssBody.innerHTML = `<tr><td colspan="6" class="empty">${escapeHtml(pgss.hint || "No pg_stat_statements rows yet.")}</td></tr>`;
  }

  updateCharts(engine.series || []);

  if (prevStatus !== "idle" && engine.status === "idle") {
    loadRuns();
  }
}

async function loadStatus() {
  try {
    const data = await apiFetch("/api/status");
    if (data.db_connected && data.db_info) {
      $("dbMeta").textContent = `${data.db_info.database} @ PostgreSQL ${data.db_info.server_version} (user: ${data.db_info.user})`;
      showBanner("");
    } else {
      $("dbMeta").textContent = "Database disconnected";
      showBanner(`Database connection error: ${data.db_error || "unreachable"}`);
    }

    const schemaBadge = $("schemaBadge");
    if (data.schema_initialized && data.catalog_schema_ready) {
      schemaBadge.textContent = "workload_sim: Ready";
      schemaBadge.className = "pill pill-ok";
      $("initSchemaBtn").classList.add("hidden");
    } else if (data.schema_initialized && !data.catalog_schema_ready) {
      schemaBadge.textContent = "workload_sim: Upgrade Needed";
      schemaBadge.className = "pill pill-warn";
      $("initSchemaBtn").textContent = "Upgrade workload_sim";
      $("initSchemaBtn").classList.remove("hidden");
    } else {
      schemaBadge.textContent = "workload_sim: Not Initialized";
      schemaBadge.className = "pill pill-warn";
      $("initSchemaBtn").textContent = "Initialize workload_sim";
      $("initSchemaBtn").classList.remove("hidden");
    }

    if (data.catalog_etl) {
      renderCatalogState(data.catalog_etl, data.pending_staged_count ?? 0, data.tmdb_configured);
    }

    if (data.max_workers) {
      $("startWorkers").max = data.max_workers;
      $("liveWorkers").max = data.max_workers;
      $("spikeWorkers").max = data.max_workers;
    }

    state.profiles = data.profiles || [];
    const select = $("profileSelect");
    if (select.options.length === 0 && state.profiles.length > 0) {
      select.innerHTML = state.profiles
        .map((p) => `<option value="${escapeHtml(p.name)}">${escapeHtml(p.name)} (${escapeHtml(p.mode)})</option>`)
        .join("");
      populateProfileForm(select.value);
    }

    renderEngineState(data.engine);
  } catch (err) {
    showBanner(err.message);
  }
}

async function loadRuns() {
  try {
    const data = await apiFetch("/api/runs?limit=50");
    state.runs = data.runs || [];
    const tbody = $("runsTableBody");

    if (state.runs.length === 0) {
      tbody.innerHTML = `<tr><td colspan="11" class="empty">No runs recorded yet.</td></tr>`;
      return;
    }

    tbody.innerHTML = state.runs
      .map((r) => {
        const delta = r.pg_delta_json || {};
        const deleted = Boolean(r.deleted_at);
        const btn = deleted
          ? `<span class="hint">Rows deleted</span>`
          : `<button class="btn btn-danger btn-sm" onclick="deleteRunData(${r.run_id})">Delete Rows</button>`;
        return `<tr>
          <td class="num">#${r.run_id}</td>
          <td>${escapeHtml(r.label || "-")}</td>
          <td><code>${escapeHtml(r.profile_name)}</code></td>
          <td>${renderStatusBadge(r.status)}</td>
          <td class="num">${fmtNum(r.duration_seconds, 1)}</td>
          <td class="num">${fmtNum(r.avg_tps, 1)}</td>
          <td class="num">${fmtNum(r.p95_ms, 2)}</td>
          <td class="num">${fmtInt(r.total_errors)}</td>
          <td class="num">${fmtBytes(delta.wal_bytes)}</td>
          <td class="num">${fmtInt(r.inserted_rentals)} / ${fmtInt(r.inserted_payments)}</td>
          <td>${btn}</td>
        </tr>`;
      })
      .join("");

    const opts = state.runs
      .map((r) => `<option value="${r.run_id}">#${r.run_id} — ${escapeHtml(r.label || r.profile_name)} (${fmtNum(r.avg_tps, 1)} TPS)</option>`)
      .join("");
    const prevA = $("compareRunA").value;
    const prevB = $("compareRunB").value;
    $("compareRunA").innerHTML = opts;
    $("compareRunB").innerHTML = opts;
    if (prevA) $("compareRunA").value = prevA;
    if (prevB) $("compareRunB").value = prevB;
    else if (state.runs.length >= 2) {
      $("compareRunA").value = String(state.runs[1].run_id);
      $("compareRunB").value = String(state.runs[0].run_id);
    }
  } catch (err) {
    showBanner(err.message);
  }
}

window.deleteRunData = async function (runId) {
  if (!confirm(`Delete public.payment and public.rental rows created by run #${runId}? (Run summary stays in workload_sim.runs)`)) {
    return;
  }
  try {
    const res = await apiFetch(`/api/runs/${runId}/data`, { method: "DELETE" });
    showBanner(`Run #${runId} cleanup complete: deleted ${res.deleted_payments} payments and ${res.deleted_rentals} rentals.`, true);
    await loadRuns();
  } catch (err) {
    showBanner(err.message);
  }
};

async function runComparison() {
  const runA = $("compareRunA").value;
  const runB = $("compareRunB").value;
  if (!runA || !runB) return;
  try {
    const comp = await apiFetch(`/api/compare?run_a=${runA}&run_b=${runB}`);
    const sd = comp.summary_diff;
    const box = $("compareResult");
    box.classList.remove("hidden");
    box.innerHTML = `
      <h3>Run #${runA} vs Run #${runB}</h3>
      <table>
        <thead>
          <tr><th>Metric</th><th class="num">Run #${runA}</th><th class="num">Run #${runB}</th><th class="num">Delta</th></tr>
        </thead>
        <tbody>
          <tr><td>Avg TPS</td><td class="num">${fmtNum(sd.avg_tps_a, 1)}</td><td class="num">${fmtNum(sd.avg_tps_b, 1)}</td><td class="num">${fmtPctSpan(sd.avg_tps_pct, false)}</td></tr>
          <tr><td>p50 Latency (ms)</td><td class="num">${fmtNum(sd.p50_a_ms, 2)}</td><td class="num">${fmtNum(sd.p50_b_ms, 2)}</td><td class="num">${fmtPctSpan(sd.p50_pct, true)}</td></tr>
          <tr><td>p95 Latency (ms)</td><td class="num">${fmtNum(sd.p95_a_ms, 2)}</td><td class="num">${fmtNum(sd.p95_b_ms, 2)}</td><td class="num">${fmtPctSpan(sd.p95_pct, true)}</td></tr>
          <tr><td>p99 Latency (ms)</td><td class="num">${fmtNum(sd.p99_a_ms, 2)}</td><td class="num">${fmtNum(sd.p99_b_ms, 2)}</td><td class="num">${fmtPctSpan(sd.p99_pct, true)}</td></tr>
          <tr><td>WAL Generated</td><td class="num">${fmtBytes(sd.wal_bytes_a)}</td><td class="num">${fmtBytes(sd.wal_bytes_b)}</td><td class="num">${fmtPctSpan(sd.wal_bytes_pct, true)}</td></tr>
          <tr><td>WAL FPI (Full-Page Images)</td><td class="num">${sd.wal_fpi_a != null ? fmtInt(sd.wal_fpi_a) : "-"}</td><td class="num">${sd.wal_fpi_b != null ? fmtInt(sd.wal_fpi_b) : "-"}</td><td class="num">${fmtPctSpan(sd.wal_fpi_pct, true)}</td></tr>
          <tr><td>WAL Records</td><td class="num">${sd.wal_records_a != null ? fmtInt(sd.wal_records_a) : "-"}</td><td class="num">${sd.wal_records_b != null ? fmtInt(sd.wal_records_b) : "-"}</td><td class="num">${fmtPctSpan(sd.wal_records_pct, true)}</td></tr>
          <tr><td>Cluster WAL (Total)</td><td class="num">${fmtBytes(sd.cluster_wal_bytes_a)}</td><td class="num">${fmtBytes(sd.cluster_wal_bytes_b)}</td><td class="num">${fmtPctSpan(sd.cluster_wal_bytes_pct, true)}</td></tr>
          <tr><td>Cache Hit Ratio</td><td class="num">${fmtNum(sd.cache_hit_ratio_a, 2)}%</td><td class="num">${fmtNum(sd.cache_hit_ratio_b, 2)}%</td><td class="num">-</td></tr>
        </tbody>
      </table>
      <h3 class="mt-16">Per-Operation p95 Latency</h3>
      <table>
        <thead>
          <tr><th>Operation</th><th class="num">Run #${runA} (ms)</th><th class="num">Run #${runB} (ms)</th><th class="num">Delta</th></tr>
        </thead>
        <tbody>
          ${comp.operation_diffs
            .map(
              (o) => `<tr>
                <td><code>${escapeHtml(o.operation)}</code></td>
                <td class="num">${fmtNum(o.p95_a_ms, 2)}</td>
                <td class="num">${fmtNum(o.p95_b_ms, 2)}</td>
                <td class="num">${fmtPctSpan(o.p95_pct, true)}</td>
              </tr>`
            )
            .join("")}
        </tbody>
      </table>
    `;
  } catch (err) {
    showBanner(err.message);
  }
}

/* --------------------------------------------------------------------------
 * Screen 2: Dedicated Catalog ETL Cockpit Rendering
 * -------------------------------------------------------------------------- */
function renderCatalogState(etl, pendingStagedCount, tmdbConfigured) {
  if (!etl) return;
  const prevStatus = state.catalogStatus;
  state.catalogStatus = etl.status;

  if (pendingStagedCount !== undefined && pendingStagedCount !== null) {
    state.pendingStagedCount = pendingStagedCount;
  }
  if (tmdbConfigured !== undefined && tmdbConfigured !== null) {
    state.tmdbConfigured = tmdbConfigured;
  } else if (etl.tmdb_configured !== undefined) {
    state.tmdbConfigured = etl.tmdb_configured;
  }

  $("navCatalogDot").classList.toggle("hidden", !etl.busy);

  const keyBadge = $("tmdbKeyBadge");
  keyBadge.textContent = state.tmdbConfigured ? "TMDB Key: Configured" : "TMDB Key: Not Set (use Wikidata)";
  keyBadge.className = `pill ${state.tmdbConfigured ? "pill-ok" : "pill-warn"}`;

  $("stagedQueueBadge").textContent = `Pending Staged: ${fmtInt(state.pendingStagedCount)}`;

  const badge = $("etlStatusBadge");
  badge.textContent = (etl.status || "idle").toUpperCase();
  badge.className = `pill ${
    etl.busy ? "pill-running" : etl.status === "failed" ? "pill-warn" : "pill-idle"
  }`;

  $("etlFetchAndLoadBtn").disabled = etl.busy;
  $("etlStageOnlyBtn").disabled = etl.busy;
  $("etlPromoteBtn").disabled = etl.busy || state.pendingStagedCount === 0;
  $("etlCancelBtn").disabled = !etl.busy;

  const errBox = $("etlErrorBox");
  if (etl.error_message) {
    errBox.textContent = `Catalog ETL error: ${etl.error_message}`;
    errBox.classList.remove("hidden");
  } else {
    errBox.classList.add("hidden");
  }

  // 6 KPIs
  $("etlStagedStat").textContent = `${fmtInt(etl.staged_count)} / ${fmtInt(etl.requested_count)}`;
  $("etlStageRate").textContent = `${fmtNum(etl.stage_seconds, 1)}s (${fmtNum(etl.stage_rate, 1)} films/s)`;
  $("etlLoadedFilmsStat").textContent = `${fmtInt(etl.loaded_films)} films`;
  $("etlLoadRate").textContent = `${fmtNum(etl.load_seconds, 1)}s (${fmtNum(etl.load_rate, 1)} films/s)`;
  $("etlRelatedStat").textContent = `${fmtInt(etl.loaded_actors)} actors / ${fmtInt(etl.loaded_inventory)} inv`;
  $("etlLinksStat").textContent = `film_actor: ${fmtInt(etl.loaded_film_actors)} | film_cat: ${fmtInt(etl.loaded_film_categories)}`;
  const pgLatest = etl.pg_latest || {};
  const pgDelta = etl.pg_delta || {};
  const act = pgLatest.activity || {};
  const displayWal = etl.load_wal_bytes ?? pgDelta.wal_bytes ?? 0;
  const displayFpi = etl.load_wal_fpi ?? pgDelta.wal_fpi;
  const displayClusterWal = etl.cluster_load_wal_bytes ?? pgDelta.cluster_wal_bytes;
  const displayWalSource = etl.wal_source === "backend" ? "backend" : pgDelta.wal_source;

  $("etlWalStat").textContent = fmtBytes(displayWal);
  const etlWalParts = [`${fmtNum((etl.wal_bytes_per_sec || 0) / 1024, 1)} KB/s`];
  if (displayFpi !== null && displayFpi !== undefined) {
    etlWalParts.push(`FPI: ${fmtInt(displayFpi)}`);
  }
  if (
    displayWalSource === "backend" &&
    displayClusterWal !== null &&
    displayClusterWal !== undefined
  ) {
    etlWalParts.push(`Cluster: ${fmtBytes(displayClusterWal)}`);
  }
  $("etlWalRateStat").textContent = etlWalParts.join(" | ");
  $("etlWorkersStat").textContent = fmtInt(etl.active_load_workers ?? 0);
  $("etlSessionsStat").textContent = `PG catalog: ${act.catalog_workers ?? 0} | lock waits: ${act.lock_waiting ?? 0}`;

  const cacheHit = pgDelta.cache_hit_ratio ?? (pgLatest.database || {}).cache_hit_ratio;
  $("etlCacheHitStat").textContent = cacheHit !== null && cacheHit !== undefined ? `${fmtNum(cacheHit, 2)}%` : "-";
  $("etlBlksReadStat").textContent = `Disk reads: ${fmtInt(pgDelta.blks_read ?? 0)} blks`;

  if (etl.hit_api_limit) {
    $("etlApiLimitHint").textContent = "API result limit reached for the selected year range.";
  } else if (etl.batch_id) {
    $("etlApiLimitHint").textContent = `Active/Last Batch #${etl.batch_id} (${etl.source})`;
  } else {
    $("etlApiLimitHint").textContent = "Waiting for batch...";
  }

  // Recent titles chips
  const recentEl = $("etlRecentTitles");
  const titles = etl.recent_titles || [];
  if (titles.length === 0) {
    recentEl.innerHTML = `<div class="empty">No catalog activity yet.</div>`;
  } else {
    recentEl.innerHTML = titles
      .map(
        (t) => `<span class="title-chip ${escapeHtml(t.phase)}">[${escapeHtml(t.phase)}] ${escapeHtml(t.title)} (${t.year}) &middot; ${t.rating} &middot; ${t.actors} actors</span>`
      )
      .join("");
  }

  // Live 5-table + staging row breakdown
  const breakdownBody = $("catRowBreakdownBody");
  if (etl.staged_count > 0 || etl.total_prod_rows > 0) {
    breakdownBody.innerHTML = [
      ["workload_sim.catalog_staging", "Phase 1 (COPY)", etl.staged_count],
      ["public.actor", "Phase 2 (Dedup Bulk)", etl.loaded_actors],
      ["public.film", "Phase 2 (Parallel)", etl.loaded_films],
      ["public.film_actor", "Phase 2 (Parallel)", etl.loaded_film_actors],
      ["public.film_category", "Phase 2 (Parallel)", etl.loaded_film_categories],
      ["public.inventory", "Phase 2 (Parallel)", etl.loaded_inventory],
    ]
      .map(
        ([tbl, phase, cnt]) => `<tr>
          <td><code>${tbl}</code></td>
          <td>${phase}</td>
          <td class="num">${fmtInt(cnt)}</td>
        </tr>`
      )
      .join("");
  }

  // Catalog Postgres Internals table
  const catTbls = (pgDelta.tables && pgDelta.tables.length > 0) ? pgDelta.tables : (pgLatest.tables || []);
  const catTblBody = $("catPgTablesBody");
  if (catTbls.length > 0) {
    catTblBody.innerHTML = catTbls
      .map(
        (t) => `<tr>
          <td><code>${escapeHtml(t.table_name)}</code></td>
          <td class="num">${fmtInt(t.seq_scan)}</td>
          <td class="num">${fmtInt(t.idx_scan)}</td>
          <td class="num">${fmtInt(t.n_tup_ins)}</td>
          <td class="num">${fmtInt(t.n_tup_upd)}</td>
          <td class="num">${fmtInt(t.n_live_tup)}</td>
          <td class="num">${fmtInt(t.n_dead_tup)}</td>
          <td class="num">${escapeHtml(t.table_size || "-")}</td>
        </tr>`
      )
      .join("");
  }

  // Catalog pg_stat_statements
  const catPgss = pgLatest.pg_stat_statements || {};
  $("catPgssHint").textContent = catPgss.hint || "";
  const catPgssBody = $("catPgssBody");
  if (catPgss.available && catPgss.top_queries && catPgss.top_queries.length > 0) {
    catPgssBody.innerHTML = catPgss.top_queries
      .map(
        (q) => `<tr>
          <td class="num">${fmtInt(q.calls)}</td>
          <td class="num">${fmtNum(q.total_exec_ms, 1)}</td>
          <td class="num">${fmtNum(q.mean_exec_ms, 2)}</td>
          <td class="num">${fmtInt(q.rows)}</td>
          <td class="num">${fmtInt(q.shared_blks_hit)} / ${fmtInt(q.shared_blks_read)}</td>
          <td class="sql-cell">${escapeHtml(q.query)}</td>
        </tr>`
      )
      .join("");
  } else {
    catPgssBody.innerHTML = `<tr><td colspan="6" class="empty">${escapeHtml(catPgss.hint || "No catalog SQL queries recorded yet.")}</td></tr>`;
  }

  updateCatalogCharts(etl.series || []);

  // Reload batch history when an ETL job transitions from busy -> idle/completed/failed
  const wasBusy = prevStatus === "staging" || prevStatus === "loading" || prevStatus === "cancelling";
  if (wasBusy && !etl.busy) {
    loadCatalogBatches();
    loadStatus();
  }
}

async function loadCatalogBatches() {
  try {
    const data = await apiFetch("/api/catalog/batches?limit=50");
    state.catalogBatches = data.batches || [];
    state.pendingStagedCount = data.pending_staged_count ?? 0;
    $("stagedQueueBadge").textContent = `Pending Staged: ${fmtInt(state.pendingStagedCount)}`;
    $("etlPromoteBtn").disabled =
      state.catalogStatus === "staging" ||
      state.catalogStatus === "loading" ||
      state.catalogStatus === "cancelling" ||
      state.pendingStagedCount === 0;

    const tbody = $("catalogBatchesBody");
    if (!data.catalog_schema_ready) {
      tbody.innerHTML = `<tr><td colspan="10" class="empty">Click "Upgrade workload_sim" in the topbar to enable Catalog ETL tables.</td></tr>`;
      return;
    }

    if (state.catalogBatches.length === 0) {
      tbody.innerHTML = `<tr><td colspan="10" class="empty">No catalog batches yet.</td></tr>`;
      return;
    }

    tbody.innerHTML = state.catalogBatches
      .map((b) => {
        const deleted = Boolean(b.deleted_at);
        const btn = deleted
          ? `<span class="hint">Deleted</span>`
          : `<button class="btn btn-danger btn-sm" onclick="deleteCatalogBatch(${b.batch_id})">Delete Batch</button>`;
        return `<tr>
          <td class="num">#${b.batch_id}</td>
          <td><code>${escapeHtml(b.source)}</code></td>
          <td>${b.year_from}&ndash;${b.year_to}</td>
          <td>${renderStatusBadge(b.status)}</td>
          <td class="num">${fmtInt(b.requested_count)} / ${fmtInt(b.staged_count)}</td>
          <td class="num">${fmtInt(b.loaded_films)} / ${fmtInt(b.loaded_actors)} / ${fmtInt(b.loaded_inventory)}</td>
          <td class="num">${fmtNum(b.stage_seconds, 2)}</td>
          <td class="num">${fmtNum(b.load_seconds, 2)}</td>
          <td class="num">${fmtBytes(b.load_wal_bytes)}</td>
          <td>${btn}</td>
        </tr>`;
      })
      .join("");

    const opts = state.catalogBatches
      .map(
        (b) => `<option value="${b.batch_id}">#${b.batch_id} — ${escapeHtml(b.source)} (${b.year_from}-${b.year_to}, ${fmtInt(b.loaded_films)} films)</option>`
      )
      .join("");
    const prevA = $("compareBatchA").value;
    const prevB = $("compareBatchB").value;
    $("compareBatchA").innerHTML = opts;
    $("compareBatchB").innerHTML = opts;
    if (prevA) $("compareBatchA").value = prevA;
    if (prevB) $("compareBatchB").value = prevB;
    else if (state.catalogBatches.length >= 2) {
      $("compareBatchA").value = String(state.catalogBatches[1].batch_id);
      $("compareBatchB").value = String(state.catalogBatches[0].batch_id);
    }
  } catch (err) {
    showBanner(err.message);
  }
}

async function runBatchComparison() {
  const batchA = $("compareBatchA").value;
  const batchB = $("compareBatchB").value;
  if (!batchA || !batchB) return;
  try {
    const comp = await apiFetch(`/api/catalog/compare?batch_a=${batchA}&batch_b=${batchB}`);
    const d = comp.diff;
    const box = $("batchCompareResult");
    box.classList.remove("hidden");
    box.innerHTML = `
      <h3>Batch #${batchA} vs Batch #${batchB}</h3>
      <table>
        <thead>
          <tr><th>Metric</th><th class="num">Batch #${batchA}</th><th class="num">Batch #${batchB}</th><th class="num">Delta</th></tr>
        </thead>
        <tbody>
          <tr><td>Staged Films</td><td class="num">${fmtInt(d.staged_count_a)}</td><td class="num">${fmtInt(d.staged_count_b)}</td><td class="num">${fmtPctSpan(d.staged_count_pct, false)}</td></tr>
          <tr><td>Stage Time (s)</td><td class="num">${fmtNum(d.stage_seconds_a, 2)}</td><td class="num">${fmtNum(d.stage_seconds_b, 2)}</td><td class="num">${fmtPctSpan(d.stage_seconds_pct, true)}</td></tr>
          <tr><td>Stage Rate (films/s)</td><td class="num">${fmtNum(d.stage_rate_a, 2)}</td><td class="num">${fmtNum(d.stage_rate_b, 2)}</td><td class="num">${fmtPctSpan(d.stage_rate_pct, false)}</td></tr>
          <tr><td>Loaded Films</td><td class="num">${fmtInt(d.loaded_films_a)}</td><td class="num">${fmtInt(d.loaded_films_b)}</td><td class="num">${fmtPctSpan(d.loaded_films_pct, false)}</td></tr>
          <tr><td>Total Prod Rows</td><td class="num">${fmtInt(d.total_prod_rows_a)}</td><td class="num">${fmtInt(d.total_prod_rows_b)}</td><td class="num">${fmtPctSpan(d.total_prod_rows_pct, false)}</td></tr>
          <tr><td>Load Time (s)</td><td class="num">${fmtNum(d.load_seconds_a, 2)}</td><td class="num">${fmtNum(d.load_seconds_b, 2)}</td><td class="num">${fmtPctSpan(d.load_seconds_pct, true)}</td></tr>
          <tr><td>Load Rate (films/s)</td><td class="num">${fmtNum(d.load_rate_a, 2)}</td><td class="num">${fmtNum(d.load_rate_b, 2)}</td><td class="num">${fmtPctSpan(d.load_rate_pct, false)}</td></tr>
          <tr><td>Total Load WAL</td><td class="num">${fmtBytes(d.load_wal_bytes_a)}</td><td class="num">${fmtBytes(d.load_wal_bytes_b)}</td><td class="num">${fmtPctSpan(d.load_wal_bytes_pct, true)}</td></tr>
          <tr><td>WAL / Film</td><td class="num">${fmtBytes(d.wal_per_film_a)}</td><td class="num">${fmtBytes(d.wal_per_film_b)}</td><td class="num">${fmtPctSpan(d.wal_per_film_pct, true)}</td></tr>
          <tr><td>WAL FPI (Full-Page Images)</td><td class="num">${d.load_wal_fpi_a != null ? fmtInt(d.load_wal_fpi_a) : "-"}</td><td class="num">${d.load_wal_fpi_b != null ? fmtInt(d.load_wal_fpi_b) : "-"}</td><td class="num">${fmtPctSpan(d.load_wal_fpi_pct, true)}</td></tr>
          <tr><td>WAL Records</td><td class="num">${d.load_wal_records_a != null ? fmtInt(d.load_wal_records_a) : "-"}</td><td class="num">${d.load_wal_records_b != null ? fmtInt(d.load_wal_records_b) : "-"}</td><td class="num">${fmtPctSpan(d.load_wal_records_pct, true)}</td></tr>
          <tr><td>Cluster WAL (Total)</td><td class="num">${fmtBytes(d.cluster_load_wal_bytes_a)}</td><td class="num">${fmtBytes(d.cluster_load_wal_bytes_b)}</td><td class="num">${fmtPctSpan(d.cluster_load_wal_bytes_pct, true)}</td></tr>
        </tbody>
      </table>
    `;
  } catch (err) {
    showBanner(err.message);
  }
}

window.deleteCatalogBatch = async function (batchId) {
  if (!confirm(`Delete all films, inventory, links, and exclusive actors created by Catalog Batch #${batchId}?`)) {
    return;
  }
  try {
    const res = await apiFetch(`/api/catalog/batches/${batchId}/data`, { method: "DELETE" });
    showBanner(
      `Batch #${batchId} deleted: ${res.deleted_films} films, ${res.deleted_actors} actors, ${res.deleted_inventory} inventory, ${res.deleted_rentals} rentals, ${res.deleted_payments} payments.`,
      true
    );
    await loadCatalogBatches();
    await loadStatus();
  } catch (err) {
    showBanner(err.message);
  }
};

function readCatalogImportForm(autoLoad) {
  return {
    source: $("etlSource").value,
    count: Number($("etlCount").value),
    year_from: Number($("etlYearFrom").value),
    year_to: Number($("etlYearTo").value),
    max_actors_per_film: Number($("etlMaxActors").value),
    copies_per_store: Number($("etlCopies").value),
    load_workers: Number($("etlLoadWorkers").value),
    auto_load: autoLoad,
  };
}

/* --------------------------------------------------------------------------
 * WebSockets (one dedicated live stream per workload)
 * -------------------------------------------------------------------------- */
function connectWebSocket() {
  const proto = location.protocol === "https:" ? "wss" : "ws";
  const ws = new WebSocket(`${proto}://${location.host}/ws/live`);
  state.ws = ws;
  ws.onmessage = (evt) => {
    try {
      renderEngineState(JSON.parse(evt.data));
    } catch {
      // ignore malformed frame
    }
  };
  ws.onclose = () => setTimeout(connectWebSocket, 2000);
}

function connectCatalogWebSocket() {
  const proto = location.protocol === "https:" ? "wss" : "ws";
  const ws = new WebSocket(`${proto}://${location.host}/ws/catalog`);
  state.catalogWs = ws;
  ws.onmessage = (evt) => {
    try {
      const msg = JSON.parse(evt.data);
      renderCatalogState(msg.etl, msg.pending_staged_count, msg.tmdb_configured);
    } catch {
      // ignore malformed frame
    }
  };
  ws.onclose = () => setTimeout(connectCatalogWebSocket, 2000);
}

/* --------------------------------------------------------------------------
 * Event Wiring
 * -------------------------------------------------------------------------- */
function wireEvents() {
  // Topbar screen switcher + browser history
  $("navOltpBtn").addEventListener("click", () => switchScreen("oltpScreen", true));
  $("navCatalogBtn").addEventListener("click", () => switchScreen("catalogScreen", true));
  window.addEventListener("popstate", () => {
    switchScreen(window.location.pathname === "/catalog" ? "catalogScreen" : "oltpScreen", false);
  });

  // Scoped tab switching per screen
  document.querySelectorAll(".tab").forEach((btn) => {
    btn.addEventListener("click", () => {
      const group = btn.dataset.tabGroup;
      document.querySelectorAll(`.tab[data-tab-group="${group}"]`).forEach((b) => b.classList.remove("active"));
      document.querySelectorAll(`.tab-panel[data-tab-group="${group}"]`).forEach((p) => p.classList.remove("active"));
      btn.classList.add("active");
      $(btn.dataset.tab).classList.add("active");
      if (btn.dataset.tab === "historyTab") loadRuns();
      if (btn.dataset.tab === "catHistoryTab") loadCatalogBatches();
    });
  });

  $("profileSelect").addEventListener("change", (e) => populateProfileForm(e.target.value));

  $("initSchemaBtn").addEventListener("click", async () => {
    try {
      await apiFetch("/api/init", { method: "POST" });
      showBanner("Initialized / upgraded workload_sim schema successfully.", true);
      await loadStatus();
      await loadRuns();
      await loadCatalogBatches();
    } catch (err) {
      showBanner(err.message);
    }
  });

  $("startBtn").addEventListener("click", async () => {
    try {
      state.liveControlsDirty = false;
      await apiFetch("/api/run/start", {
        method: "POST",
        body: JSON.stringify({
          profile: $("profileSelect").value,
          label: $("runLabel").value.trim(),
          workers: Number($("startWorkers").value),
          duration_seconds: Number($("startDuration").value),
          think_time_ms: Number($("startThinkMs").value),
          distribution: $("startDistribution").value,
          weights: readWeightInputs(),
        }),
      });
      showBanner("");
    } catch (err) {
      showBanner(err.message);
    }
  });

  $("stopBtn").addEventListener("click", async () => {
    try {
      await apiFetch("/api/run/stop", { method: "POST" });
      await loadRuns();
    } catch (err) {
      showBanner(err.message);
    }
  });

  $("pauseBtn").addEventListener("click", async () => {
    try {
      const ep = state.engineStatus === "paused" ? "/api/run/resume" : "/api/run/pause";
      await apiFetch(ep, { method: "POST" });
    } catch (err) {
      showBanner(err.message);
    }
  });

  $("liveWorkers").addEventListener("input", (e) => {
    state.liveControlsDirty = true;
    $("liveWorkersVal").textContent = e.target.value;
  });
  $("liveThink").addEventListener("input", (e) => {
    state.liveControlsDirty = true;
    $("liveThinkVal").textContent = e.target.value;
  });
  $("liveDistribution").addEventListener("change", () => {
    state.liveControlsDirty = true;
  });
  for (const key of ["browse_films", "check_inventory", "checkout", "return_rental", "update_customer"]) {
    $(`w_${key}`).addEventListener("input", () => {
      state.liveControlsDirty = true;
      updateWeightsTotal();
    });
  }
  updateWeightsTotal();

  $("applyLiveBtn").addEventListener("click", async () => {
    try {
      await apiFetch("/api/run/controls", {
        method: "PATCH",
        body: JSON.stringify({
          workers: Number($("liveWorkers").value),
          think_time_ms: Number($("liveThink").value),
          distribution: $("liveDistribution").value,
          weights: readWeightInputs(),
        }),
      });
      state.liveControlsDirty = false;
      showBanner("Live load controls updated.", true);
    } catch (err) {
      showBanner(err.message);
    }
  });

  $("spikeBtn").addEventListener("click", async () => {
    try {
      await apiFetch("/api/run/spike", {
        method: "POST",
        body: JSON.stringify({
          workers: Number($("spikeWorkers").value),
          duration_seconds: Number($("spikeDuration").value),
          think_time_ms: 0,
        }),
      });
      state.liveControlsDirty = false;
      showBanner("Spike triggered!", true);
    } catch (err) {
      showBanner(err.message);
    }
  });

  $("compareBtn").addEventListener("click", runComparison);
  $("refreshRunsBtn").addEventListener("click", loadRuns);

  // Catalog ETL controls
  $("etlFetchAndLoadBtn").addEventListener("click", async () => {
    try {
      const res = await apiFetch("/api/catalog/import", {
        method: "POST",
        body: JSON.stringify(readCatalogImportForm(true)),
      });
      renderCatalogState(res.etl, undefined, undefined);
      showBanner(`Started Catalog ETL Batch #${res.batch_id} (Fetch & Load).`, true);
    } catch (err) {
      showBanner(err.message);
    }
  });

  $("etlStageOnlyBtn").addEventListener("click", async () => {
    try {
      const res = await apiFetch("/api/catalog/import", {
        method: "POST",
        body: JSON.stringify(readCatalogImportForm(false)),
      });
      renderCatalogState(res.etl, undefined, undefined);
      showBanner(`Started Catalog ETL Batch #${res.batch_id} (Stage Only).`, true);
    } catch (err) {
      showBanner(err.message);
    }
  });

  $("etlPromoteBtn").addEventListener("click", async () => {
    try {
      const res = await apiFetch("/api/catalog/load", {
        method: "POST",
        body: JSON.stringify({ load_workers: Number($("etlLoadWorkers").value) }),
      });
      renderCatalogState(res.etl, res.pending_count, undefined);
      showBanner(`Promoting ${res.pending_count} staged films to production...`, true);
    } catch (err) {
      showBanner(err.message);
    }
  });

  $("etlCancelBtn").addEventListener("click", async () => {
    try {
      const res = await apiFetch("/api/catalog/cancel", { method: "POST" });
      renderCatalogState(res.etl, undefined, undefined);
    } catch (err) {
      showBanner(err.message);
    }
  });

  $("etlRefreshBtn").addEventListener("click", async () => {
    await loadCatalogBatches();
    const d = await apiFetch("/api/catalog/status").catch(() => null);
    if (d) renderCatalogState(d.etl, d.pending_staged_count, d.tmdb_configured);
  });

  $("compareBatchBtn").addEventListener("click", runBatchComparison);
  $("refreshBatchesBtn").addEventListener("click", loadCatalogBatches);
}

window.addEventListener("DOMContentLoaded", async () => {
  initCharts();
  wireEvents();
  switchScreen(window.location.pathname === "/catalog" ? "catalogScreen" : "oltpScreen", false);
  await loadStatus();
  await loadRuns();
  await loadCatalogBatches();
  connectWebSocket();
  connectCatalogWebSocket();
});
