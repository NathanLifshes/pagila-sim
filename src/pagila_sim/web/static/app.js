const state = {
  activeScreen: "oltpScreen",
  historyDataset: "oltp",
  profiles: [],
  runs: [],
  catalogBatches: [],
  catalogStatus: "idle",
  engineStatus: "idle",
  ws: null,
  catalogWs: null,
  tpsChart: null,
  ioWalChart: null,
  etlThroughputChart: null,
  etlPgImpactChart: null,
  liveControlsDirty: false,
  pendingStagedCount: 0,
  tmdbConfigured: false,
  dbSettings: null,
  settingsFilter: {
    oltp: { category: "All", search: "", modifiedOnly: false },
    cat: { category: "All", search: "", modifiedOnly: false },
  },
  latestOltpMonitor: null,
  latestOltpBackendIo: null,
  latestCatMonitor: null,
  latestCatBackendIo: null,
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

function fmtDurationMs(ms) {
  if (ms === null || ms === undefined || Number.isNaN(Number(ms))) return "-";
  const val = Number(ms);
  if (val < 1000) return `${val.toFixed(1)} ms`;
  if (val < 60_000) return `${(val / 1000).toFixed(2)} s`;
  if (val < 3_600_000) return `${(val / 60_000).toFixed(1)} min`;
  return `${(val / 3_600_000).toFixed(2)} h`;
}

function escapeHtml(text) {
  return String(text ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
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

function setTabBadge(id, text, cls = "") {
  const el = $(id);
  if (!el) return;
  if (!text) {
    el.classList.add("hidden");
    el.textContent = "";
    return;
  }
  el.textContent = text;
  el.className = `tab-badge${cls ? " " + cls : ""}`;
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
 * 3-Screen Router (/  <->  /catalog  <->  /history)
 * -------------------------------------------------------------------------- */
function screenFromPath(pathname) {
  if (pathname === "/catalog") return "catalogScreen";
  if (pathname === "/history") return "historyScreen";
  return "oltpScreen";
}

function pathForScreen(screenId) {
  if (screenId === "catalogScreen") return "/catalog";
  if (screenId === "historyScreen") return "/history";
  return "/";
}

function switchScreen(screenId, pushUrl = true) {
  const allowed = ["oltpScreen", "catalogScreen", "historyScreen"];
  const target = allowed.includes(screenId) ? screenId : "oltpScreen";
  state.activeScreen = target;

  for (const id of allowed) {
    const el = $(id);
    if (el) {
      el.classList.toggle("hidden", id !== target);
      el.classList.toggle("active", id === target);
    }
  }

  $("navOltpBtn").classList.toggle("active", target === "oltpScreen");
  $("navCatalogBtn").classList.toggle("active", target === "catalogScreen");
  $("navHistoryBtn").classList.toggle("active", target === "historyScreen");

  // Keep live pills hidden on /history while preserving right grid track for dead-center nav
  const isHistory = target === "historyScreen";
  $("engineStatus").classList.toggle("hidden", isHistory);
  $("phaseBadge").classList.toggle("hidden", isHistory);

  if (pushUrl) {
    const nextPath = pathForScreen(target);
    if (window.location.pathname !== nextPath) {
      window.history.pushState({ screen: target }, "", nextPath);
    }
  }

  const titles = {
    oltpScreen: "Renting OLTP — Pagila Workload Simulator",
    catalogScreen: "Catalog ETL — Pagila Workload Simulator",
    historyScreen: "History & Compare — Pagila Workload Simulator",
  };
  document.title = titles[target];

  requestAnimationFrame(() => {
    if (target === "oltpScreen") {
      if (state.tpsChart) state.tpsChart.resize();
      if (state.ioWalChart) state.ioWalChart.resize();
    } else if (target === "catalogScreen") {
      if (state.etlThroughputChart) state.etlThroughputChart.resize();
      if (state.etlPgImpactChart) state.etlPgImpactChart.resize();
    }
  });

  if (target === "catalogScreen") {
    apiFetch("/api/catalog/status")
      .then((d) => renderCatalogState(d.etl, d.pending_staged_count, d.tmdb_configured))
      .catch(() => {});
  } else if (target === "historyScreen") {
    loadRuns();
    loadCatalogBatches();
  }
}

/* --------------------------------------------------------------------------
 * Chart.js Setup (real PostgreSQL 18 metrics — no p50/p95/p99 charts)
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
          label: "Active",
          data: [],
          borderColor: "#38bdf8",
          borderWidth: 2,
          tension: 0.2,
          pointRadius: 0,
          pointHoverRadius: 3,
          yAxisID: "y1",
        },
        {
          label: "Waiting",
          data: [],
          borderColor: "#f59e0b",
          borderWidth: 2,
          tension: 0.2,
          pointRadius: 0,
          pointHoverRadius: 3,
          yAxisID: "y1",
        },
        {
          label: "Blocked",
          data: [],
          borderColor: "#ef4444",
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

  state.ioWalChart = new Chart($("ioWalChart"), {
    type: "line",
    data: {
      labels: [],
      datasets: [
        {
          label: "OLTP WAL (KB/s)",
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
          label: "IO Read (KB/s)",
          data: [],
          borderColor: "#38bdf8",
          borderWidth: 2,
          tension: 0.28,
          pointRadius: 0,
          pointHoverRadius: 3,
        },
        {
          label: "IO Write (KB/s)",
          data: [],
          borderColor: "#22c55e",
          borderWidth: 2,
          tension: 0.28,
          pointRadius: 0,
          pointHoverRadius: 3,
        },
        {
          label: "Evictions/s",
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
          label: "Catalog WAL (KB/s)",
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
          label: "Catalog I/O (KB/s)",
          data: [],
          borderColor: "#38bdf8",
          borderWidth: 2,
          tension: 0.28,
          pointRadius: 0,
          pointHoverRadius: 3,
        },
        {
          label: "Waiting Sessions",
          data: [],
          borderColor: "#f59e0b",
          borderWidth: 2,
          borderDash: [4, 4],
          stepped: true,
          pointRadius: 0,
          pointHoverRadius: 3,
          yAxisID: "y1",
        },
      ],
    },
    options: buildChartOptions("#fbbf24"),
  });
}

function updateCharts(series) {
  if (!state.tpsChart || !state.ioWalChart || !Array.isArray(series)) return;
  const labels = series.map((p) => `${Math.round(p.elapsed_s)}s`);

  state.tpsChart.data.labels = labels;
  state.tpsChart.data.datasets[0].data = series.map((p) => p.tps);
  state.tpsChart.data.datasets[1].data = series.map((p) => p.active_sessions ?? p.workers ?? 0);
  state.tpsChart.data.datasets[2].data = series.map((p) => p.waiting_sessions ?? 0);
  state.tpsChart.data.datasets[3].data = series.map((p) => p.blocked_sessions ?? 0);
  state.tpsChart.update("none");

  state.ioWalChart.data.labels = labels;
  state.ioWalChart.data.datasets[0].data = series.map((p) => p.wal_kb_s ?? 0);
  state.ioWalChart.data.datasets[1].data = series.map((p) => p.io_read_kb_s ?? 0);
  state.ioWalChart.data.datasets[2].data = series.map((p) => p.io_write_kb_s ?? 0);
  state.ioWalChart.data.datasets[3].data = series.map((p) => p.evictions_per_sec ?? 0);
  state.ioWalChart.update("none");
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
  state.etlPgImpactChart.data.datasets[0].data = series.map((p) => p.wal_kb_s ?? 0);
  state.etlPgImpactChart.data.datasets[1].data = series.map(
    (p) => p.io_total_kb_s ?? ((p.io_read_kb_s ?? 0) + (p.io_write_kb_s ?? 0))
  );
  state.etlPgImpactChart.data.datasets[2].data = series.map((p) => p.waiting_sessions ?? 0);
  state.etlPgImpactChart.update("none");
}

/* --------------------------------------------------------------------------
 * Shared PostgreSQL 18 Deep DBA Monitor Renderers (both live screens)
 * -------------------------------------------------------------------------- */
function renderMonitorTabs(prefix, monitor, backendIoTotals, workloadApp, ckptRequestedDelta = 0) {
  if (!monitor) return;
  const waitsEl = $(`${prefix}WaitsContent`);
  const ioEl = $(`${prefix}IoContent`);
  const memEl = $(`${prefix}MemContent`);

  const chains = monitor.blocking_chains || [];
  const waits = monitor.wait_events || [];
  const locks = monitor.locks || [];
  const sessions = monitor.sessions || [];
  const cp = monitor.checkpointer || {};
  const bg = monitor.bgwriter || {};
  const mem = monitor.memory || {};
  const vac = monitor.vacuum_tx || {};
  const storage = monitor.storage || {};
  const bc = monitor.buffercache || {};
  const pgIo = monitor.pg_stat_io || {};

  const cpTimed = Number(cp.num_timed || 0);
  const cpReq = Number(cp.num_requested || 0);
  const cpTotal = cpTimed + cpReq;
  const cpReqPct = cpTotal > 0 ? (cpReq / cpTotal) * 100 : 0;
  const cpDelta = Number(ckptRequestedDelta || 0);
  const cpWarn = cp.available && (cpDelta > 0 || cpReqPct >= 10);
  const cpBadgeText = cpDelta > 0
    ? `+${fmtInt(cpDelta)} req in run`
    : cpReqPct >= 10
      ? `${fmtNum(cpReqPct, 1)}% requested`
      : `Healthy (${fmtNum(cpReqPct, 1)}% req)`;

  // Update tab alert badges
  setTabBadge(
    `${prefix}WaitsBadge`,
    chains.length > 0 ? `${chains.length} blk` : "",
    ""
  );
  setTabBadge(
    `${prefix}IoBadge`,
    cpWarn ? "req ckpt" : "",
    "warn"
  );
  setTabBadge(
    `${prefix}MemBadge`,
    Number(mem.temp_files || 0) > 0 ? "spills" : "",
    "warn"
  );

  // --- Tab 1: Waits & Blocks ---
  const chainsHtml = chains.length
    ? chains
        .map(
          (c) => `<div class="chain-alert">
            <div class="chain-title">
              <span>Blocking Chain Detected (pg_blocking_pids)</span>
              <span>${(c.victim_pids || []).length} waiting &middot; ${fmtNum(c.blocker_age_s, 1)}s</span>
            </div>
            <div class="chain-grid">
              <div class="chain-node">
                <div><strong>Blocker PID ${c.blocker_pid}</strong> ${renderStatusBadge(c.blocker_state)}</div>
                <div class="hint">${escapeHtml(c.blocker_app || "-")} &middot; held ${fmtNum(c.blocker_age_s, 1)}s</div>
                <div class="chain-sql">${escapeHtml(c.blocker_query || "")}</div>
              </div>
              <div class="chain-arrow">&larr; blocks &larr;</div>
              <div class="chain-node">
                <div><strong>Blocked PIDs: ${(c.victim_pids || []).join(", ")}</strong> <span class="tab-badge">${escapeHtml(c.victim_wait || "Lock")}</span></div>
                <div class="chain-sql">${escapeHtml(c.victim_query || "")}</div>
              </div>
            </div>
          </div>`
        )
        .join("")
    : `<div class="monitor-box"><span class="pill pill-ok">CLEAR</span> <span class="hint">No active blocking chains in <code>pg_blocking_pids(pid)</code>.</span></div>`;

  const totalWaitCount = waits.reduce((acc, w) => acc + Number(w.count || 0), 0) || 1;
  const waitsHtml = waits.length
    ? waits
        .map((w) => {
          const pct = Math.min(100, Math.round((Number(w.count || 0) / totalWaitCount) * 100));
          const fillCls = w.wait_event_type === "Lock" ? "err" : w.wait_event_type === "LWLock" ? "warn" : "";
          return `<div>
            <div class="wait-row-head">
              <span><code>${escapeHtml(w.wait_event_type)}:${escapeHtml(w.wait_event)}</code></span>
              <span class="num"><strong>${fmtInt(w.count)}</strong></span>
            </div>
            <div class="progress-track"><div class="progress-fill ${fillCls}" style="width:${pct}%"></div></div>
          </div>`;
        })
        .join("")
    : `<div class="empty">No active sessions right now.</div>`;

  const locksRows = locks.length
    ? locks
        .map(
          (l) => `<tr>
            <td><code>${escapeHtml(l.mode)}</code></td>
            <td class="hint">${escapeHtml(l.relations || "-")}</td>
            <td class="num">${fmtInt(l.granted_count)}</td>
            <td class="num ${Number(l.waiting_count) > 0 ? "delta-bad" : ""}">${fmtInt(l.waiting_count)}</td>
          </tr>`
        )
        .join("")
    : `<tr><td colspan="4" class="empty">No locks captured.</td></tr>`;

  const sessRows = sessions.length
    ? sessions
        .map((s) => {
          const isMatch = s.application_name === workloadApp;
          const blks = s.blocking_pids || [];
          const blkText = blks.length > 0 ? `by ${blks.join(",")}` : "-";
          const waitText = s.wait_event_type ? `${s.wait_event_type}:${s.wait_event}` : "CPU / Running";
          return `<tr class="${isMatch ? "highlight-row" : ""}">
            <td class="num">${s.pid}</td>
            <td>${escapeHtml(s.application_name || "-")}</td>
            <td>${renderStatusBadge(s.state)}</td>
            <td><code>${escapeHtml(waitText)}</code></td>
            <td class="num">${fmtNum(s.tx_age_s, 1)}s</td>
            <td class="${blks.length > 0 ? "delta-bad" : "hint"}">${escapeHtml(blkText)}</td>
            <td class="sql-cell">${escapeHtml(s.query || "")}</td>
          </tr>`;
        })
        .join("")
    : `<tr><td colspan="7" class="empty">No other active database sessions.</td></tr>`;

  waitsEl.innerHTML = `
    ${chainsHtml}
    <div class="monitor-grid-2">
      <div class="monitor-box">
        <div class="monitor-box-head"><h4>Wait Events (pg_stat_activity)</h4><span class="hint">active sessions</span></div>
        <div class="wait-list">${waitsHtml}</div>
      </div>
      <div class="monitor-box">
        <div class="monitor-box-head"><h4>Lock Mode Summary (pg_locks)</h4><span class="hint">held vs waiting</span></div>
        <div class="table-wrap">
          <table>
            <thead><tr><th>Mode</th><th>Relations</th><th class="num">Held</th><th class="num">Wait</th></tr></thead>
            <tbody>${locksRows}</tbody>
          </table>
        </div>
      </div>
    </div>
    <div class="monitor-box">
      <div class="monitor-box-head">
        <h4>Live Sessions (pg_stat_activity)</h4>
        <span class="hint">Highlighted: <code>${escapeHtml(workloadApp)}</code></span>
      </div>
      <div class="table-wrap">
        <table>
          <thead><tr><th class="num">PID</th><th>Application</th><th>State</th><th>Wait Event</th><th class="num">Tx Age</th><th>Blocking</th><th>SQL</th></tr></thead>
          <tbody>${sessRows}</tbody>
        </table>
      </div>
    </div>
  `;

  // --- Tab 2: I/O & Checkpoints ---
  const bIo = backendIoTotals && backendIoTotals.io_source === "backend" ? backendIoTotals : null;
  const ioRows = pgIo.rows || [];
  const ioTableRows = ioRows.length
    ? ioRows
        .map(
          (r) => `<tr>
            <td>${escapeHtml(r.backend_type)}</td>
            <td><code>${escapeHtml(r.object)}</code></td>
            <td><code>${escapeHtml(r.context)}</code></td>
            <td class="num">${fmtInt(r.reads)} (${fmtBytes(r.read_bytes)})</td>
            <td class="num">${fmtInt(r.writes)} (${fmtBytes(r.write_bytes)})</td>
            <td class="num">${fmtInt(r.extends)}</td>
            <td class="num">${fmtInt(r.hits)}</td>
            <td class="num ${Number(r.evictions) > 1000 ? "delta-bad" : ""}">${fmtInt(r.evictions)}</td>
            <td class="num">${fmtInt(r.fsyncs)}</td>
            <td class="num">${fmtNum(r.read_time_ms, 1)} / ${fmtNum(r.write_time_ms, 1)}</td>
          </tr>`
        )
        .join("")
    : `<tr><td colspan="10" class="empty">${escapeHtml(pgIo.error || "No pg_stat_io rows recorded yet.")}</td></tr>`;

  ioEl.innerHTML = `
    <div class="monitor-box">
      <div class="monitor-box-head">
        <h4>Isolated Per-Workload I/O &mdash; pg_stat_get_backend_io(pid)</h4>
        <span class="pill pill-ok"><code>${escapeHtml(workloadApp)}</code></span>
      </div>
      ${
        bIo
          ? `<div class="mini-metrics">
              <div class="mini-metric"><div class="mini-metric-label">Reads / Bytes</div><div class="mini-metric-val">${fmtInt(bIo.reads)} / ${fmtBytes(bIo.read_bytes)}</div></div>
              <div class="mini-metric"><div class="mini-metric-label">Writes / Bytes</div><div class="mini-metric-val">${fmtInt(bIo.writes)} / ${fmtBytes(bIo.write_bytes)}</div></div>
              <div class="mini-metric"><div class="mini-metric-label">Extends</div><div class="mini-metric-val">${fmtInt(bIo.extends)} (${fmtBytes(bIo.extend_bytes)})</div></div>
              <div class="mini-metric"><div class="mini-metric-label">Buffer Hits</div><div class="mini-metric-val">${fmtInt(bIo.hits)}</div></div>
              <div class="mini-metric"><div class="mini-metric-label">Evictions</div><div class="mini-metric-val ${Number(bIo.evictions) > 500 ? "warn" : ""}">${fmtInt(bIo.evictions)}</div></div>
              <div class="mini-metric"><div class="mini-metric-label">R / W Time (ms)</div><div class="mini-metric-val">${fmtNum(bIo.read_time_ms, 1)} / ${fmtNum(bIo.write_time_ms, 1)}</div></div>
            </div>`
          : `<div class="hint">Start a ${escapeHtml(workloadApp)} run/batch to accumulate isolated per-backend I/O deltas.</div>`
      }
    </div>
    <div class="monitor-grid-2">
      <div class="monitor-box">
        <div class="monitor-box-head">
          <h4>Checkpointer (pg_stat_checkpointer)</h4>
          <span class="pill ${cpWarn ? "pill-warn" : "pill-ok"}">${cpBadgeText}</span>
        </div>
        ${
          cp.available
            ? `<div class="mini-metrics">
                <div class="mini-metric"><div class="mini-metric-label">num_timed</div><div class="mini-metric-val">${fmtInt(cpTimed)}</div></div>
                <div class="mini-metric"><div class="mini-metric-label">num_requested</div><div class="mini-metric-val ${cpWarn ? "warn" : ""}">${fmtInt(cpReq)}</div></div>
                <div class="mini-metric"><div class="mini-metric-label">buffers_written</div><div class="mini-metric-val">${fmtInt(cp.buffers_written)}</div></div>
                <div class="mini-metric" title="${fmtNum(cp.write_time_ms, 1)} ms"><div class="mini-metric-label">write_time</div><div class="mini-metric-val">${fmtDurationMs(cp.write_time_ms)}</div></div>
                <div class="mini-metric" title="${fmtNum(cp.sync_time_ms, 1)} ms"><div class="mini-metric-label">sync_time</div><div class="mini-metric-val">${fmtDurationMs(cp.sync_time_ms)}</div></div>
                <div class="mini-metric"><div class="mini-metric-label">slru_written</div><div class="mini-metric-val">${fmtInt(cp.slru_written)}</div></div>
              </div>`
            : `<div class="hint">${escapeHtml(cp.error || "pg_stat_checkpointer unavailable")}</div>`
        }
      </div>
      <div class="monitor-box">
        <div class="monitor-box-head"><h4>BGWriter (pg_stat_bgwriter)</h4><span class="pill pill-muted">PG 17/18</span></div>
        ${
          bg.available
            ? `<div class="mini-metrics">
                <div class="mini-metric"><div class="mini-metric-label">buffers_clean</div><div class="mini-metric-val">${fmtInt(bg.buffers_clean)}</div></div>
                <div class="mini-metric"><div class="mini-metric-label">maxwritten_clean</div><div class="mini-metric-val ${Number(bg.maxwritten_clean) > 0 ? "warn" : ""}">${fmtInt(bg.maxwritten_clean)}</div></div>
                <div class="mini-metric"><div class="mini-metric-label">buffers_alloc</div><div class="mini-metric-val">${fmtInt(bg.buffers_alloc)}</div></div>
              </div>
              <p class="hint" style="margin:8px 0 0;">Non-zero <code>maxwritten_clean</code> means BGWriter hit <code>bgwriter_lru_maxpages</code> before cleaning enough buffers.</p>`
            : `<div class="hint">${escapeHtml(bg.error || "pg_stat_bgwriter unavailable")}</div>`
        }
      </div>
    </div>
    <div class="monitor-box">
      <div class="monitor-box-head"><h4>Cluster I/O Matrix (pg_stat_io)</h4><span class="hint">PG 18 byte columns &amp; track_io_timing</span></div>
      <div class="table-wrap">
        <table>
          <thead><tr><th>Backend Type</th><th>Object</th><th>Context</th><th class="num">Reads (Bytes)</th><th class="num">Writes (Bytes)</th><th class="num">Extends</th><th class="num">Hits</th><th class="num">Evictions</th><th class="num">Fsyncs</th><th class="num">R / W (ms)</th></tr></thead>
          <tbody>${ioTableRows}</tbody>
        </table>
      </div>
    </div>
  `;

  // --- Tab 3: Memory, Storage & Vacuum ---
  const bcHtml = bc.available
    ? `<div class="hint" style="margin-bottom:8px;"><strong>${fmtNum(bc.used_pct, 1)}%</strong> of ${fmtNum(bc.total_mb, 0)} MB used &middot; <strong>${fmtNum(bc.dirty_pct, 1)}%</strong> dirty buffers</div>
       <div class="progress-track" style="margin-bottom:10px;"><div class="progress-fill" style="width:${Math.min(100, Number(bc.used_pct || 0))}%"></div></div>
       <div class="table-wrap"><table>
         <thead><tr><th>Relation in RAM</th><th class="num">RAM (MB)</th><th class="num">Dirty %</th></tr></thead>
         <tbody>${(bc.top_relations || []).map((r) => `<tr><td><code>${escapeHtml(r.relation_name)}</code></td><td class="num">${fmtNum(r.ram_mb, 2)}</td><td class="num">${fmtNum(r.dirty_pct, 1)}%</td></tr>`).join("") || `<tr><td colspan="3" class="empty">No cached relations found.</td></tr>`}</tbody>
       </table></div>`
    : `<div class="hint-box">${escapeHtml(bc.hint || "Optional extension pg_buffercache is not installed.")}</div>`;

  const walDir = storage.wal_dir || {};
  const walDirHtml = walDir.available
    ? `<div class="mini-metrics" style="margin-bottom:10px;">
         <div class="mini-metric"><div class="mini-metric-label">Database Size</div><div class="mini-metric-val">${escapeHtml(storage.database_size_pretty || "-")}</div></div>
         <div class="mini-metric"><div class="mini-metric-label">pg_wal Files</div><div class="mini-metric-val">${fmtInt(walDir.file_count)}</div></div>
         <div class="mini-metric"><div class="mini-metric-label">pg_wal Total</div><div class="mini-metric-val">${escapeHtml(walDir.total_pretty || "-")}</div></div>
       </div>`
    : `<div class="mini-metrics" style="margin-bottom:10px;">
         <div class="mini-metric"><div class="mini-metric-label">Database Size</div><div class="mini-metric-val">${escapeHtml(storage.database_size_pretty || "-")}</div></div>
       </div>
       <div class="hint-box" style="margin-bottom:10px;">${escapeHtml(walDir.hint || "pg_ls_waldir() permission not granted.")}</div>`;

  const activeVacs = vac.active_vacuums || [];
  const vacProgressHtml = activeVacs.length
    ? activeVacs
        .map(
          (v) => `<div class="vac-item" style="margin-bottom:8px;">
            <div class="wait-row-head">
              <span><strong>PID ${v.pid}</strong> &middot; <code>${escapeHtml(v.relation_name)}</code> (${escapeHtml(v.phase)})</span>
              <span class="num"><strong>${fmtNum(v.progress_pct, 1)}%</strong></span>
            </div>
            <div class="progress-track"><div class="progress-fill warn" style="width:${Math.min(100, Number(v.progress_pct || 0))}%"></div></div>
            <div class="hint" style="margin-top:4px;">Pages: ${fmtInt(v.heap_blks_scanned)} / ${fmtInt(v.heap_blks_total)} &middot; Vacuumed: ${fmtInt(v.heap_blks_vacuumed)} &middot; Idx passes: ${fmtInt(v.index_vacuum_count)}</div>
          </div>`
        )
        .join("")
    : `<div class="hint" style="margin-bottom:8px;">No active <code>pg_stat_progress_vacuum</code> workers right now.</div>`;

  const deadRows = (vac.dead_tables || [])
    .map(
      (t) => `<tr>
        <td><code>${escapeHtml(t.table_name)}</code></td>
        <td class="num">${fmtInt(t.n_live_tup)}</td>
        <td class="num">${fmtInt(t.n_dead_tup)}</td>
        <td class="num ${Number(t.dead_tuple_pct) >= 15 ? "delta-bad" : ""}">${fmtNum(t.dead_tuple_pct, 1)}%</td>
        <td class="hint">${escapeHtml(t.last_vacuum ? String(t.last_vacuum).slice(0, 19) : "never")}</td>
      </tr>`
    )
    .join("");

  const topTblRows = (storage.top_tables || [])
    .map(
      (t) => `<tr>
        <td><code>${escapeHtml(t.table_name)}</code></td>
        <td class="num">${escapeHtml(t.heap_pretty)}</td>
        <td class="num">${escapeHtml(t.index_pretty)}</td>
        <td class="num"><strong>${escapeHtml(t.total_pretty)}</strong></td>
      </tr>`
    )
    .join("");

  const xidPct = Number(vac.xid_wraparound_pct || 0);
  memEl.innerHTML = `
    <div class="monitor-grid-2">
      <div class="monitor-box">
        <div class="monitor-box-head"><h4>Memory &amp; Temp Spills</h4></div>
        <div class="mini-metrics" style="margin-bottom:12px;">
          <div class="mini-metric"><div class="mini-metric-label">temp_files</div><div class="mini-metric-val ${Number(mem.temp_files) > 0 ? "err" : ""}">${fmtInt(mem.temp_files)}</div></div>
          <div class="mini-metric"><div class="mini-metric-label">temp_bytes</div><div class="mini-metric-val ${Number(mem.temp_bytes) > 0 ? "err" : ""}">${fmtBytes(mem.temp_bytes)}</div></div>
          <div class="mini-metric"><div class="mini-metric-label">wal_buffers_full</div><div class="mini-metric-val ${Number(mem.wal_buffers_full) > 0 ? "warn" : ""}">${fmtInt(mem.wal_buffers_full)}</div></div>
          <div class="mini-metric"><div class="mini-metric-label">Cache Hit Ratio</div><div class="mini-metric-val">${mem.cache_hit_ratio !== null && mem.cache_hit_ratio !== undefined ? fmtNum(mem.cache_hit_ratio, 2) + "%" : "-"}</div></div>
          <div class="mini-metric"><div class="mini-metric-label">Deadlocks</div><div class="mini-metric-val ${Number(mem.deadlocks) > 0 ? "err" : ""}">${fmtInt(mem.deadlocks)}</div></div>
        </div>
        <div class="monitor-box-head"><h4>pg_buffercache RAM Breakdown</h4></div>
        ${bcHtml}
      </div>
      <div class="monitor-box">
        <div class="monitor-box-head">
          <h4>Autovacuum &amp; Transaction Health</h4>
          <span class="pill ${xidPct > 50 ? "pill-warn" : "pill-ok"}">XID: ${fmtNum(xidPct, 2)}% of 2B</span>
        </div>
        <div class="mini-metrics" style="margin-bottom:8px;">
          <div class="mini-metric"><div class="mini-metric-label">Oldest Open Tx</div><div class="mini-metric-val ${Number(vac.oldest_open_tx_s) > 30 ? "err" : ""}">${fmtNum(vac.oldest_open_tx_s, 1)}s</div></div>
          <div class="mini-metric"><div class="mini-metric-label">Oldest Idle-in-Tx</div><div class="mini-metric-val ${Number(vac.oldest_idle_in_tx_s) > 10 ? "err" : ""}">${fmtNum(vac.oldest_idle_in_tx_s, 1)}s</div></div>
          <div class="mini-metric"><div class="mini-metric-label">age(datfrozenxid)</div><div class="mini-metric-val">${vac.xid_age !== null && vac.xid_age !== undefined ? fmtInt(vac.xid_age) : "-"}</div></div>
        </div>
        <div class="progress-track" style="margin-bottom:10px;"><div class="progress-fill ok" style="width:${Math.max(2, Math.min(100, xidPct))}%"></div></div>
        ${vacProgressHtml}
        <div class="table-wrap">
          <table>
            <thead><tr><th>Table</th><th class="num">Live</th><th class="num">Dead</th><th class="num">Dead %</th><th>Last Vacuum</th></tr></thead>
            <tbody>${deadRows || `<tr><td colspan="5" class="empty">No user table tuple stats yet.</td></tr>`}</tbody>
          </table>
        </div>
      </div>
    </div>
    <div class="monitor-box">
      <div class="monitor-box-head"><h4>Storage &amp; WAL Footprint</h4></div>
      ${walDirHtml}
      <div class="table-wrap">
        <table>
          <thead><tr><th>Relation</th><th class="num">Heap</th><th class="num">Index</th><th class="num">Total</th></tr></thead>
          <tbody>${topTblRows || `<tr><td colspan="4" class="empty">No storage stats yet.</td></tr>`}</tbody>
        </table>
      </div>
    </div>
  `;
}

function renderSettingsPanel(prefix) {
  const container = $(`${prefix}SettingsContent`);
  if (!container) return;
  const data = state.dbSettings;
  if (!data) {
    container.innerHTML = `<div class="empty">Loading pg_settings...</div>`;
    return;
  }

  const modCount = Number(data.modified_count || 0);
  setTabBadge("oltpSettingsBadge", modCount > 0 ? `${modCount} modified` : "", "info");
  setTabBadge("catSettingsBadge", modCount > 0 ? `${modCount} modified` : "", "info");

  if (!data.available) {
    container.innerHTML = `<div class="hint-box">${escapeHtml(data.error || "Unable to read pg_settings.")}</div>`;
    return;
  }

  const f = state.settingsFilter[prefix];
  const cats = ["All", ...(data.categories || [])];
  const q = f.search.trim().toLowerCase();
  const filtered = (data.settings || []).filter((s) => {
    if (f.category !== "All" && s.category !== f.category) return false;
    if (f.modifiedOnly && !s.modified) return false;
    if (q && !`${s.name} ${s.category} ${s.source_display} ${s.hint}`.toLowerCase().includes(q)) return false;
    return true;
  });

  const rowsHtml = filtered.length
    ? filtered
        .map(
          (s) => `<tr>
            <td><code>${escapeHtml(s.name)}</code>${s.modified ? `<span class="modified-pill">MODIFIED</span>` : ""}</td>
            <td class="hint">${escapeHtml(s.category)}</td>
            <td class="num"><strong>${escapeHtml(s.display_value)}</strong></td>
            <td class="num hint">${escapeHtml(s.display_boot_val)}</td>
            <td class="hint">${escapeHtml(s.source_display)} <code>(${escapeHtml(s.context)})</code></td>
            <td class="sql-cell">${escapeHtml(s.hint)}</td>
          </tr>`
        )
        .join("")
    : `<tr><td colspan="6" class="empty">No matching PostgreSQL variables.</td></tr>`;

  container.innerHTML = `
    <div class="settings-toolbar">
      <div class="cat-pills">
        ${cats
          .map(
            (c) => `<button type="button" class="cat-pill${f.category === c ? " active" : ""}" data-settings-prefix="${prefix}" data-settings-cat="${escapeHtml(c)}">${escapeHtml(c)}</button>`
          )
          .join("")}
      </div>
      <span class="pill pill-muted">READ-ONLY &middot; pagila_sim never runs ALTER SYSTEM</span>
    </div>
    <div class="settings-filter-row">
      <input type="text" id="${prefix}SettingsSearch" placeholder="Search variable name, source, or DBA hint..." value="${escapeHtml(f.search)}" />
      <label class="check-label">
        <input type="checkbox" id="${prefix}SettingsModOnly" ${f.modifiedOnly ? "checked" : ""} />
        Modified only (<code>setting != boot_val</code>)
      </label>
      <button type="button" class="btn btn-secondary btn-sm" id="${prefix}SettingsRefresh">Refresh</button>
      <span class="hint">${filtered.length} of ${data.total_count} shown</span>
    </div>
    <div class="table-wrap">
      <table>
        <thead>
          <tr><th>Variable</th><th>Category</th><th class="num">Current Value</th><th class="num">Default (boot_val)</th><th>Source / Context</th><th>DBA Hint</th></tr>
        </thead>
        <tbody>${rowsHtml}</tbody>
      </table>
    </div>
  `;

  container.querySelectorAll("[data-settings-cat]").forEach((btn) => {
    btn.addEventListener("click", () => {
      state.settingsFilter[prefix].category = btn.dataset.settingsCat;
      renderSettingsPanel(prefix);
    });
  });

  const searchInput = $(`${prefix}SettingsSearch`);
  if (searchInput) {
    searchInput.addEventListener("input", (e) => {
      const pos = e.target.selectionStart;
      state.settingsFilter[prefix].search = e.target.value;
      renderSettingsPanel(prefix);
      const next = $(`${prefix}SettingsSearch`);
      if (next) {
        next.focus();
        next.setSelectionRange(pos, pos);
      }
    });
  }

  const modCheck = $(`${prefix}SettingsModOnly`);
  if (modCheck) {
    modCheck.addEventListener("change", (e) => {
      state.settingsFilter[prefix].modifiedOnly = e.target.checked;
      renderSettingsPanel(prefix);
    });
  }

  const refBtn = $(`${prefix}SettingsRefresh`);
  if (refBtn) {
    refBtn.addEventListener("click", () => loadDbSettings());
  }
}

async function loadDbSettings() {
  try {
    state.dbSettings = await apiFetch("/api/db/settings");
    renderSettingsPanel("oltp");
    renderSettingsPanel("cat");
  } catch (err) {
    state.dbSettings = { available: false, error: err.message, settings: [], modified_count: 0 };
    renderSettingsPanel("oltp");
    renderSettingsPanel("cat");
  }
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
  const total = w.browse_films + w.check_inventory + w.checkout + w.return_rental + w.update_customer;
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
  statusEl.className = `pill pill-${engine.status === "running" ? "running" : engine.status === "paused" ? "paused" : "idle"}${state.activeScreen === "historyScreen" ? " hidden" : ""}`;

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
  const mon = engine.pg_monitor;
  const sessSum = (mon && mon.sessions_summary) || {};
  const waitEvents = (mon && mon.wait_events) || [];
  const mem = (mon && mon.memory) || {};

  $("kpiTps").textContent = fmtNum(win.tps ?? overall.tps ?? 0, 1);
  $("kpiTotalOps").textContent = `Total: ${fmtInt(overall.count || 0)} ops | ${metrics.elapsed_seconds || 0}s`;

  const wCount = sessSum.waiting ?? act.waiting ?? 0;
  const bCount = sessSum.blocked ?? 0;
  $("kpiWaitsBlocks").textContent = `${fmtInt(wCount)} wait / ${fmtInt(bCount)} blk`;
  const topNonCpu = waitEvents.find((w) => w.wait_event_type !== "CPU");
  $("kpiTopWait").textContent = topNonCpu
    ? `Top wait: ${topNonCpu.wait_event_type}:${topNonCpu.wait_event}`
    : "No active waits";

  $("kpiWorkers").textContent = `${ctrl.active_workers ?? 0} / ${ctrl.target_workers ?? 0}`;
  $("kpiSessions").textContent = `PG active: ${sessSum.active ?? act.active ?? 0}/${sessSum.max_connections || "?"} | idle in tx: ${sessSum.idle_in_tx ?? act.idle_in_tx ?? 0}`;

  $("kpiWal").textContent = fmtBytes(pgDelta.wal_bytes ?? 0);
  const walParts = [`${fmtNum((engine.wal_bytes_per_sec || 0) / 1024, 1)} KB/s`];
  if (pgDelta.wal_fpi !== null && pgDelta.wal_fpi !== undefined) {
    walParts.push(`FPI: ${fmtInt(pgDelta.wal_fpi)}`);
  }
  if (pgDelta.wal_source === "backend" && pgDelta.cluster_wal_bytes !== null && pgDelta.cluster_wal_bytes !== undefined) {
    walParts.push(`Cluster: ${fmtBytes(pgDelta.cluster_wal_bytes)}`);
  }
  $("kpiWalRate").textContent = walParts.join(" | ");

  const cacheHit = pgDelta.cache_hit_ratio ?? (pgLatest.database || {}).cache_hit_ratio;
  $("kpiCacheHit").textContent = cacheHit !== null && cacheHit !== undefined ? `${fmtNum(cacheHit, 2)}%` : "-";
  $("kpiIoSummary").textContent = `R: ${fmtNum((engine.io_read_bytes_per_sec || 0) / 1024, 1)} | W: ${fmtNum((engine.io_write_bytes_per_sec || 0) / 1024, 1)} KB/s | Ev: ${fmtNum(engine.evictions_per_sec || 0, 1)}/s`;

  $("kpiErrors").textContent = fmtInt(overall.errors || 0);
  $("kpiInserted").textContent = `Rentals: ${fmtInt(artifacts.inserted_rentals)} | Pay: ${fmtInt(artifacts.inserted_payments)} | Temp: ${fmtBytes(mem.temp_bytes ?? 0)}`;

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

  const tbls = pgDelta.tables && pgDelta.tables.length > 0 ? pgDelta.tables : pgLatest.tables || [];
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

  if (mon) {
    state.latestOltpMonitor = mon;
    state.latestOltpBackendIo = engine.backend_io_totals || null;
    renderMonitorTabs(
      "oltp",
      mon,
      state.latestOltpBackendIo,
      "pagila-sim:worker",
      engine.ckpt_requested_delta || 0
    );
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
  badge.className = `pill ${etl.busy ? "pill-running" : etl.status === "failed" ? "pill-warn" : "pill-idle"}`;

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

  const pgLatest = etl.pg_latest || {};
  const pgDelta = etl.pg_delta || {};
  const act = pgLatest.activity || {};
  const mon = etl.pg_monitor;
  const sessSum = (mon && mon.sessions_summary) || {};
  const waitEvents = (mon && mon.wait_events) || [];
  const mem = (mon && mon.memory) || {};
  const bIo = etl.backend_io_totals || {};

  $("etlStagedStat").textContent = `${fmtInt(etl.staged_count)} / ${fmtInt(etl.requested_count)}`;
  $("etlStageRate").textContent = `Stage: ${fmtNum(etl.stage_seconds, 1)}s | Loaded: ${fmtInt(etl.loaded_films)} (${fmtNum(etl.load_rate, 1)} f/s)`;

  const wCount = sessSum.waiting ?? act.waiting ?? 0;
  const bCount = sessSum.blocked ?? 0;
  $("etlWaitsBlocks").textContent = `${fmtInt(wCount)} wait / ${fmtInt(bCount)} blk`;
  const topNonCpu = waitEvents.find((w) => w.wait_event_type !== "CPU");
  $("etlTopWait").textContent = topNonCpu
    ? `Top wait: ${topNonCpu.wait_event_type}:${topNonCpu.wait_event}`
    : "No active waits";

  $("etlWorkersStat").textContent = fmtInt(etl.active_load_workers ?? 0);
  $("etlSessionsStat").textContent = `PG catalog: ${sessSum.catalog_workers ?? act.catalog_workers ?? 0} | waiting: ${fmtInt(wCount)}`;

  const displayWal = etl.load_wal_bytes ?? pgDelta.wal_bytes ?? 0;
  const displayFpi = etl.load_wal_fpi ?? pgDelta.wal_fpi;
  const displayClusterWal = etl.cluster_load_wal_bytes ?? pgDelta.cluster_wal_bytes;
  const displayWalSource = etl.wal_source === "backend" ? "backend" : pgDelta.wal_source;

  $("etlWalStat").textContent = fmtBytes(displayWal);
  const etlWalParts = [`${fmtNum((etl.wal_bytes_per_sec || 0) / 1024, 1)} KB/s`];
  if (displayFpi !== null && displayFpi !== undefined) {
    etlWalParts.push(`FPI: ${fmtInt(displayFpi)}`);
  }
  if (displayWalSource === "backend" && displayClusterWal !== null && displayClusterWal !== undefined) {
    etlWalParts.push(`Cluster: ${fmtBytes(displayClusterWal)}`);
  }
  $("etlWalRateStat").textContent = etlWalParts.join(" | ");

  const cacheHit = pgDelta.cache_hit_ratio ?? (pgLatest.database || {}).cache_hit_ratio;
  $("etlCacheHitStat").textContent = cacheHit !== null && cacheHit !== undefined ? `${fmtNum(cacheHit, 2)}%` : "-";
  $("etlIoSummary").textContent = `R: ${fmtNum((etl.io_read_bytes_per_sec || 0) / 1024, 1)} | W: ${fmtNum((etl.io_write_bytes_per_sec || 0) / 1024, 1)} KB/s | Ext: ${fmtInt(bIo.extends ?? 0)}`;

  $("etlRelatedStat").textContent = `${fmtInt(etl.loaded_actors)} actors / ${fmtInt(etl.loaded_inventory)} inv`;
  $("etlLinksStat").textContent = `film_actor: ${fmtInt(etl.loaded_film_actors)} | Temp: ${fmtBytes(mem.temp_bytes ?? 0)}`;

  if (etl.hit_api_limit) {
    $("etlApiLimitHint").textContent = "API result limit reached for the selected year range.";
  } else if (etl.batch_id) {
    $("etlApiLimitHint").textContent = `Active/Last Batch #${etl.batch_id} (${etl.source})`;
  } else {
    $("etlApiLimitHint").textContent = "Waiting for batch...";
  }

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

  const catTbls = pgDelta.tables && pgDelta.tables.length > 0 ? pgDelta.tables : pgLatest.tables || [];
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

  if (mon) {
    state.latestCatMonitor = mon;
    state.latestCatBackendIo = etl.backend_io_totals || null;
    renderMonitorTabs(
      "cat",
      mon,
      state.latestCatBackendIo,
      "pagila-sim:catalog",
      etl.ckpt_requested_delta || 0
    );
  }

  updateCatalogCharts(etl.series || []);

  const wasBusy = prevStatus === "staging" || prevStatus === "loading" || prevStatus === "cancelling";
  if (wasBusy && !etl.busy) {
    loadCatalogBatches();
    loadStatus();
  }
}

/* --------------------------------------------------------------------------
 * Screen 3: Dedicated History & Compare (/history)
 * -------------------------------------------------------------------------- */
function updateHistorySummaryCards() {
  $("histRunsCount").textContent = fmtInt(state.runs.length);
  $("histBatchesCount").textContent = fmtInt(state.catalogBatches.length);

  const p95Vals = state.runs.map((r) => Number(r.p95_ms)).filter((v) => Number.isFinite(v) && v > 0);
  $("histBestP95").textContent = p95Vals.length > 0 ? `${fmtNum(Math.min(...p95Vals), 2)} ms` : "-";

  const loadRates = state.catalogBatches
    .map((b) => (Number(b.load_seconds) > 0 && Number(b.loaded_films) > 0 ? Number(b.loaded_films) / Number(b.load_seconds) : 0))
    .filter((v) => v > 0);
  $("histBestLoadRate").textContent = loadRates.length > 0 ? `${fmtNum(Math.max(...loadRates), 1)} f/s` : "-";
}

function switchHistoryDataset(dataset) {
  state.historyDataset = dataset === "catalog" ? "catalog" : "oltp";
  const isOltp = state.historyDataset === "oltp";
  $("histOltpBtn").classList.toggle("active", isOltp);
  $("histCatBtn").classList.toggle("active", !isOltp);
  $("histOltpPanel").classList.toggle("hidden", !isOltp);
  $("histCatPanel").classList.toggle("hidden", isOltp);
}

async function loadRuns() {
  try {
    const data = await apiFetch("/api/runs?limit=50");
    state.runs = data.runs || [];
    updateHistorySummaryCards();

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

async function loadCatalogBatches() {
  try {
    const data = await apiFetch("/api/catalog/batches?limit=50");
    state.catalogBatches = data.batches || [];
    state.pendingStagedCount = data.pending_staged_count ?? 0;
    updateHistorySummaryCards();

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
 * WebSockets (live streams for OLTP & Catalog ETL)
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
  $("navOltpBtn").addEventListener("click", () => switchScreen("oltpScreen", true));
  $("navCatalogBtn").addEventListener("click", () => switchScreen("catalogScreen", true));
  $("navHistoryBtn").addEventListener("click", () => switchScreen("historyScreen", true));
  window.addEventListener("popstate", () => {
    switchScreen(screenFromPath(window.location.pathname), false);
  });

  // Scoped tab switching for live screens
  document.querySelectorAll(".tab[data-tab-group]").forEach((btn) => {
    btn.addEventListener("click", () => {
      const group = btn.dataset.tabGroup;
      document.querySelectorAll(`.tab[data-tab-group="${group}"]`).forEach((b) => b.classList.remove("active"));
      document.querySelectorAll(`.tab-panel[data-tab-group="${group}"]`).forEach((p) => p.classList.remove("active"));
      btn.classList.add("active");
      $(btn.dataset.tab).classList.add("active");
      if (btn.dataset.tab === "oltpSettingsTab" || btn.dataset.tab === "catSettingsTab") {
        if (!state.dbSettings) loadDbSettings();
      }
    });
  });

  // History dataset toggle
  $("histOltpBtn").addEventListener("click", () => switchHistoryDataset("oltp"));
  $("histCatBtn").addEventListener("click", () => switchHistoryDataset("catalog"));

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
    await loadDbSettings();
  });

  $("compareBatchBtn").addEventListener("click", runBatchComparison);
  $("refreshBatchesBtn").addEventListener("click", loadCatalogBatches);
}

window.addEventListener("DOMContentLoaded", async () => {
  initCharts();
  wireEvents();
  switchScreen(screenFromPath(window.location.pathname), false);
  await loadStatus();
  await loadDbSettings();
  await loadRuns();
  await loadCatalogBatches();
  connectWebSocket();
  connectCatalogWebSocket();
});
