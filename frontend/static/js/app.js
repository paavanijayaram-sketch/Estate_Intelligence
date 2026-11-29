/* ============================================================
   ESTATE INTELLIGENCE — LIGHT SAAS WORKSPACE CONTROLLER
   ============================================================ */

const STATE = {
    activeModule: "command-center",
    mePage: 1,
    pollTimer: null,
    streamTimer: null,
};

const PLOTLY_LAYOUT_BASE = {
    paper_bgcolor: "rgba(0,0,0,0)",
    plot_bgcolor: "rgba(0,0,0,0)",
    font: { color: "#6B7280", size: 11, family: "sans-serif" },
    margin: { t: 18, r: 16, b: 38, l: 48 },
    xaxis: { gridcolor: "#F3F4F6", zerolinecolor: "#E5E7EB" },
    yaxis: { gridcolor: "#F3F4F6", zerolinecolor: "#E5E7EB" },
};

const CLUSTER_COLORS = [
    "#7C5CFC", "#2DD4BF", "#FBBF24", "#EC4899", "#3B82F6", "#10B981", "#F97316"
];

function fmtINR(val) {
    if (val === null || val === undefined || isNaN(val)) return "--";
    const num = Number(val);
    if (num >= 1e7) return `₹${(num / 1e7).toFixed(2)} Cr`;
    if (num >= 1e5) return `₹${(num / 1e5).toFixed(2)} Lac`;
    return `₹${num.toLocaleString("en-IN", { maximumFractionDigits: 0 })}`;
}

function fmtNum(val) {
    if (val === null || val === undefined || isNaN(val)) return "--";
    return Number(val).toLocaleString("en-IN");
}

function showBanner(msg, isError = false) {
    const el = document.getElementById("globalBanner");
    const txt = document.getElementById("globalBannerText");
    el.classList.remove("hidden", "error");
    if (isError) el.classList.add("error");
    txt.textContent = msg;
}

function hideBanner() {
    document.getElementById("globalBanner").classList.add("hidden");
}

async function apiFetch(url, options = {}) {
    const res = await fetch(url, options);
    const data = await res.json();
    if (!res.ok || data.success === false) {
        throw new Error(data.error || `HTTP ${res.status}`);
    }
    return data;
}

/* ============================================================
   NAVIGATION & SHELL
   ============================================================ */

const MODULE_META = {
    "command-center": ["Estate Intelligence Workspace", "Transforming Massive Property Data into Actionable Market Intelligence"],
    "clustering-intelligence": ["Clustering Intelligence", "Spark MLlib K-Means Segmentation, Elbow Method & What-If Analyzer"],
    "live-market-pulse": ["Live Market Pulse", "Near-Real-Time Spark RDD Micro-Batch Event Processing"],
    "market-explorer": ["Market Explorer", "India City Map, Price Distribution & Paginated Property Search"],
    "performance-lab": ["Big Data Performance Lab", "Python vs Spark RDD Benchmarks, Caching & RDD Lineage"],
    "data-reports": ["Data Management & Reports", "CSV Ingestion, Quality Profiling & Excel/CSV Exports"],
};

function switchModule(modId) {
    STATE.activeModule = modId;
    document.querySelectorAll(".nav-btn").forEach((b) => {
        b.classList.toggle("active", b.dataset.module === modId);
    });
    document.querySelectorAll(".module-view").forEach((s) => {
        s.classList.toggle("active", s.id === `mod-${modId}`);
    });
    const [title, sub] = MODULE_META[modId] || ["Estate Intelligence", ""];
    document.getElementById("topbarTitle").textContent = title;
    document.getElementById("topbarSubtitle").textContent = sub;

    if (modId !== "live-market-pulse" && STATE.streamTimer) {
        clearInterval(STATE.streamTimer);
        STATE.streamTimer = null;
    }
    refreshActiveModule();
}

function refreshActiveModule() {
    const m = STATE.activeModule;
    if (m === "command-center") loadCommandCenter();
    else if (m === "clustering-intelligence") loadClustering();
    else if (m === "live-market-pulse") loadStreaming();
    else if (m === "market-explorer") loadMarketExplorer();
    else if (m === "performance-lab") loadPerformanceLab();
    else if (m === "data-reports") loadDataManagement();
}

/* ============================================================
   MODULE 1: COMMAND CENTER (HERO 3-CARD + LOWER 2-COL)
   ============================================================ */

function renderSegmentedArcGauge(containerId, clusters, totalProps) {
    const el = document.getElementById(containerId);
    if (!clusters || !clusters.length) {
        el.innerHTML = `<div class="skeleton">No cluster data</div>`;
        return;
    }

    const totalTicks = 26;
    const cx = 140, cy = 115, rInner = 68, rOuter = 88;

    // Map ticks proportionally to clusters
    const tickColors = [];
    clusters.forEach((c, idx) => {
        const count = Math.max(1, Math.round((c.percentage / 100) * totalTicks));
        for (let i = 0; i < count; i++) {
            tickColors.push(CLUSTER_COLORS[idx % CLUSTER_COLORS.length]);
        }
    });
    while (tickColors.length < totalTicks) {
        tickColors.push(CLUSTER_COLORS[(clusters.length - 1) % CLUSTER_COLORS.length]);
    }
    const ticks = tickColors.slice(0, totalTicks);

    let paths = "";
    for (let i = 0; i < totalTicks; i++) {
        const angle = Math.PI - (i / (totalTicks - 1)) * Math.PI;
        const x1 = cx + rInner * Math.cos(angle);
        const y1 = cy - rInner * Math.sin(angle);
        const x2 = cx + rOuter * Math.cos(angle);
        const y2 = cy - rOuter * Math.sin(angle);
        paths += `<line x1="${x1.toFixed(1)}" y1="${y1.toFixed(1)}" x2="${x2.toFixed(1)}" y2="${y2.toFixed(1)}" stroke="${ticks[i]}" stroke-width="6" stroke-linecap="round" />`;
    }

    const legendHtml = clusters.slice(0, 4).map((c, idx) => `
        <span style="display:inline-flex; align-items:center; gap:5px; font-size:11.5px; color:#4B5563;">
            <span style="width:8px; height:8px; border-radius:50%; background:${CLUSTER_COLORS[idx % CLUSTER_COLORS.length]};"></span>
            ${c.label} (${c.percentage}%)
        </span>
    `).join("");

    el.innerHTML = `
        <div style="display:flex; flex-direction:column; align-items:center;">
            <svg viewBox="0 0 280 132" style="width:100%; max-width:270px; height:128px;">
                ${paths}
                <text x="140" y="92" text-anchor="middle" font-size="11" fill="#6B7280">Clustered Properties</text>
                <text x="140" y="116" text-anchor="middle" font-size="22" font-weight="700" fill="#111827">${fmtNum(totalProps)}</text>
            </svg>
            <div style="display:flex; flex-wrap:wrap; justify-content:center; gap:12px; margin-top:4px;">
                ${legendHtml}
            </div>
        </div>
    `;
}

async function loadCommandCenter() {
    try {
        const data = await apiFetch("/api/dashboard");
        updateTopbarStatus(data.pipeline, data.spark);

        const ov = data.overview;
        if (!ov) {
            showBanner(`Spark pipeline is ${data.pipeline.status}: ${data.pipeline.stage}`);
            schedulePipelinePoll();
            return;
        }
        hideBanner();

        const quality = data.quality || {};
        document.getElementById("ccTotalProps").textContent = fmtNum(ov.total_properties);
        document.getElementById("ccRetentionPill").textContent = `${quality.retention_pct || 0}% retained`;
        document.getElementById("ccOrigProps").textContent = `Out of ${fmtNum(ov.original_records)} raw listings (${ov.cities_covered} cities)`;

        document.getElementById("ccAvgPrice").textContent = fmtINR(ov.average_price);
        document.getElementById("ccAvgPpsfInline").textContent = ov.avg_price_per_sqft ? `≈ ₹${fmtNum(Math.round(ov.avg_price_per_sqft))}/sqft` : "";
        document.getElementById("ccMedianPrice").textContent = `Median: ${fmtINR(ov.median_price)} • Stream: ${data.stream.state}`;
        document.getElementById("ccClustersPill").textContent = `K = ${ov.active_clusters}`;
        document.getElementById("ccTimestamp").textContent = `Updated ${new Date(ov.computed_at * 1000).toLocaleTimeString()}`;

        // Hero Card 1 Mini Bar Chart (Top 16 cities volume colored purple/amber/gray)
        const topCities = (data.cities || []).slice(0, 15);
        Plotly.newPlot("ccMiniBarChart", [{
            x: topCities.map((c) => c.city_display),
            y: topCities.map((c) => c.properties),
            type: "bar",
            marker: {
                color: topCities.map((_, i) => i < 5 ? "#7C5CFC" : i < 10 ? "#FBBF24" : "#E5E7EB"),
                line: { width: 0 },
            },
            hovertemplate: "%{x}: %{y:,} properties<extra></extra>",
        }], {
            paper_bgcolor: "rgba(0,0,0,0)",
            plot_bgcolor: "rgba(0,0,0,0)",
            margin: { t: 6, r: 4, b: 4, l: 4 },
            xaxis: { showticklabels: false, showgrid: false, zeroline: false },
            yaxis: { showticklabels: false, showgrid: false, zeroline: false },
            bargap: 0.45,
        }, { responsive: true, displayModeBar: false });

        // Hero Card 2 Mini Area Spline (Top 8 cities avg price curve)
        const splineCities = (data.cities || []).slice(0, 8);
        Plotly.newPlot("ccMiniSplineChart", [{
            x: splineCities.map((c) => c.city_display),
            y: splineCities.map((c) => c.average_price / 1e5),
            type: "scatter",
            mode: "lines",
            line: { color: "#7C5CFC", width: 2.5, shape: "spline" },
            fill: "tozeroy",
            fillcolor: "rgba(124, 92, 252, 0.12)",
            hovertemplate: "%{x}: ₹%{y:.1f} Lac<extra></extra>",
        }], {
            paper_bgcolor: "rgba(0,0,0,0)",
            plot_bgcolor: "rgba(0,0,0,0)",
            margin: { t: 6, r: 6, b: 4, l: 6 },
            xaxis: { showticklabels: false, showgrid: false, zeroline: false },
            yaxis: { showticklabels: false, showgrid: false, zeroline: false },
        }, { responsive: true, displayModeBar: false });

        // Hero Card 3 Segmented Arc Gauge
        renderSegmentedArcGauge("ccGaugeChart", data.clusters || [], ov.total_properties);

        // Lower-Left 3-column Cards: Automated Market Insights + Top Cities
        const cardsEl = document.getElementById("ccInsightsCards");
        const insightCards = (data.insights || []).slice(0, 3).map((ins, i) => `
            <div class="mini-info-card">
                <div class="mini-card-top">
                    <span class="mini-card-icon">${i === 0 ? "★" : i === 1 ? "₹" : "◎"}</span>
                    <span>${ins.category}</span>
                </div>
                <div>
                    <h4>${ins.title}</h4>
                    <p>${ins.detail}</p>
                </div>
                <div class="mini-card-foot">
                    <span style="color:var(--accent); font-weight:600;">● Spark RDD</span>
                    <button class="pill accent" style="cursor:pointer;" onclick="switchModule('market-explorer')">Explore ↗</button>
                </div>
            </div>
        `);

        const cityCards = (data.cities || []).slice(0, 3).map((c) => `
            <div class="mini-info-card">
                <div class="mini-card-top">
                    <span class="mini-card-icon" style="background:var(--mint-soft); color:#0F766E;">⌖</span>
                    <span>${fmtNum(c.properties)} listings</span>
                </div>
                <div>
                    <h4>${c.city_display} Market</h4>
                    <p>Avg Price: <strong>${fmtINR(c.average_price)}</strong><br>Rate: ${c.avg_price_per_sqft ? "₹" + fmtNum(Math.round(c.avg_price_per_sqft)) + "/sqft" : "--"}</p>
                </div>
                <div class="mini-card-foot">
                    <span style="color:#0F766E; font-weight:600;">● City Aggregate</span>
                    <button class="pill pink" style="cursor:pointer;" onclick="filterExplorerByCity('${c.city_display}')">View Listings ↗</button>
                </div>
            </div>
        `);

        cardsEl.innerHTML = [...insightCards, ...cityCards].join("") || `<div class="skeleton">No insights yet.</div>`;

        // Lower-Right Progress Stack: Active K-Means Segments
        const segEl = document.getElementById("ccSegmentStack");
        segEl.innerHTML = (data.clusters || []).map((c, idx) => {
            const color = CLUSTER_COLORS[idx % CLUSTER_COLORS.length];
            return `
                <div class="progress-card">
                    <div class="progress-card-head">
                        <strong>${c.label} Segment</strong>
                        <span class="pill">${fmtINR(c.avg_price)}</span>
                    </div>
                    <small style="color:var(--text-muted);">${c.avg_area ? Math.round(c.avg_area) + " sqft avg" : "--"} • ${c.avg_price_per_sqft ? "₹" + fmtNum(Math.round(c.avg_price_per_sqft)) + "/sqft" : "--"}</small>
                    <div class="progress-meta">
                        <span>${fmtNum(c.count)} properties</span>
                        <strong>${c.percentage}%</strong>
                    </div>
                    <div class="progress-track">
                        <div class="progress-fill" style="width:${c.percentage}%; background:${color};"></div>
                    </div>
                </div>
            `;
        }).join("");

        const sp = data.spark;
        document.getElementById("ccEngineDetails").innerHTML = `
            <strong>Apache Spark ${sp.spark_version}</strong> • ${sp.execution_mode}<br>
            Parallelism: ${sp.default_parallelism} cores • Cached RDDs: ${sp.cached_rdds.length}
        `;
    } catch (err) {
        showBanner(`Command Center error: ${err.message}`, true);
    }
}

function filterExplorerByCity(cityName) {
    document.getElementById("meFilterLoc").value = cityName;
    switchModule("market-explorer");
}

/* ============================================================
   MODULE 2: CLUSTERING INTELLIGENCE
   ============================================================ */

async function loadClustering() {
    try {
        const data = await apiFetch("/api/clusters");
        const cs = data.cluster_summary;
        if (!cs) {
            showBanner("Clustering model is still training in Spark...");
            schedulePipelinePoll();
            return;
        }
        hideBanner();

        document.getElementById("clusterKSelect").value = String(cs.k);
        document.getElementById("clStatus").textContent = data.is_training ? "TRAINING..." : "READY";
        document.getElementById("clDuration").textContent = `Training duration: ${cs.training_duration_sec}s`;
        document.getElementById("clWssse").textContent = fmtNum(Math.round(cs.wssse));
        document.getElementById("clSilhouette").textContent = cs.silhouette_score !== null ? cs.silhouette_score : "N/A";
        document.getElementById("clRecords").textContent = fmtNum(cs.total_records);

        const cardsEl = document.getElementById("clCardsGrid");
        cardsEl.innerHTML = (cs.clusters || []).map((c, idx) => `
            <div class="kpi-card" style="border-top: 3px solid ${CLUSTER_COLORS[idx % CLUSTER_COLORS.length]}">
                <div class="kpi-label">${c.label} <span class="pill">${c.percentage}%</span></div>
                <div class="kpi-value">${fmtINR(c.avg_price)}</div>
                <div class="kpi-sub">
                    ${fmtNum(c.count)} properties • Avg Area: ${c.avg_area ? Math.round(c.avg_area) + " sqft" : "--"} •
                    ${c.avg_price_per_sqft ? "₹" + fmtNum(Math.round(c.avg_price_per_sqft)) + "/sqft" : "--"}
                </div>
            </div>
        `).join("");

        const pts = cs.scatter_sample || [];
        const byLabel = {};
        pts.forEach((p) => {
            if (!byLabel[p.cluster_label]) byLabel[p.cluster_label] = [];
            byLabel[p.cluster_label].push(p);
        });

        const traces = (cs.clusters || []).map((c, idx) => {
            const arr = byLabel[c.label] || [];
            return {
                x: arr.map((p) => p.area_sqft),
                y: arr.map((p) => p.total_price_rupees / 1e5),
                text: arr.map((p) => `${p.title}<br>${p.city} (${p.bhk} BHK)`),
                mode: "markers",
                type: "scatter",
                name: c.label,
                marker: { color: CLUSTER_COLORS[idx % CLUSTER_COLORS.length], size: 6, opacity: 0.72 },
                hovertemplate: "%{text}<br>Area: %{x} sqft<br>Price: ₹%{y:.2f} Lac<extra></extra>",
            };
        });

        traces.push({
            x: (cs.clusters || []).map((c) => c.avg_area || 1000),
            y: (cs.clusters || []).map((c) => c.avg_price / 1e5),
            text: (cs.clusters || []).map((c) => `Centroid: ${c.label}`),
            mode: "markers",
            type: "scatter",
            name: "Centroids",
            marker: { color: "#111827", size: 13, symbol: "diamond", line: { color: "#FFFFFF", width: 2 } },
        });

        Plotly.newPlot("clScatterChart", traces, {
            ...PLOTLY_LAYOUT_BASE,
            xaxis: { ...PLOTLY_LAYOUT_BASE.xaxis, title: "Area (Sqft)", range: [0, 5000] },
            yaxis: { ...PLOTLY_LAYOUT_BASE.yaxis, title: "Price (₹ Lac)", type: "log" },
            legend: { orientation: "h", y: -0.18 },
        }, { responsive: true, displayModeBar: false });

        renderElbowChart(data.elbow_analysis || []);
    } catch (err) {
        showBanner(`Clustering error: ${err.message}`, true);
    }
}

function renderElbowChart(elbow) {
    if (!elbow || !elbow.length) {
        document.getElementById("clElbowChart").innerHTML = `<div class="skeleton">Click "Compute Elbow Curve" to evaluate WSSSE across K = 2..7.</div>`;
        return;
    }
    Plotly.newPlot("clElbowChart", [{
        x: elbow.map((e) => e.k),
        y: elbow.map((e) => e.wssse),
        type: "scatter",
        mode: "lines+markers",
        line: { color: "#7C5CFC", width: 3 },
        marker: { size: 9, color: "#2DD4BF" },
    }], {
        ...PLOTLY_LAYOUT_BASE,
        xaxis: { ...PLOTLY_LAYOUT_BASE.xaxis, title: "Number of Clusters (K)", dtick: 1 },
        yaxis: { ...PLOTLY_LAYOUT_BASE.yaxis, title: "WSSSE (Within-Set Sum of Squared Errors)" },
    }, { responsive: true, displayModeBar: false });
}

/* ============================================================
   MODULE 3: LIVE MARKET PULSE (STREAMING)
   ============================================================ */

async function loadStreaming() {
    try {
        const data = await apiFetch("/api/stream/status");
        renderStreamState(data.stream);
        if (!STATE.streamTimer && STATE.activeModule === "live-market-pulse") {
            STATE.streamTimer = setInterval(async () => {
                if (STATE.activeModule !== "live-market-pulse") return;
                try {
                    const d = await apiFetch("/api/stream/status");
                    renderStreamState(d.stream);
                } catch (_) {}
            }, 1500);
        }
    } catch (err) {
        showBanner(`Streaming error: ${err.message}`, true);
    }
}

function renderStreamState(st) {
    document.getElementById("stSourceLabel").textContent = `Source: ${st.source_label}`;
    document.getElementById("stStatePill").textContent = st.state;
    document.getElementById("stQueuePill").textContent = `Queue: ${st.queue_size} / ${st.queue_maxsize}`;
    document.getElementById("stReceived").textContent = fmtNum(st.events_received);
    document.getElementById("stProcessed").textContent = fmtNum(st.events_processed);
    document.getElementById("stBatches").textContent = `Micro-batches: ${fmtNum(st.micro_batches_processed)}`;
    document.getElementById("stNewUnique").textContent = `New unique synthetic: ${fmtNum(st.new_unique_records)}`;
    document.getElementById("stRejectedDup").textContent = `${st.events_rejected} / ${st.duplicate_events}`;
    document.getElementById("stLatency").textContent = `${st.last_batch_latency_ms} ms`;
    document.getElementById("stThroughput").textContent = `${st.throughput_eps} events/sec`;
    document.getElementById("stLastTs").textContent = st.latest_timestamp
        ? `Latest micro-batch: ${new Date(st.latest_timestamp * 1000).toLocaleTimeString()}`
        : "Latest micro-batch: --";

    const mixEntries = Object.entries(st.cluster_counts || {});
    document.getElementById("stClusterMix").innerHTML = mixEntries.length
        ? "<strong>Streamed Cluster Breakdown:</strong> " + mixEntries.map(([k, v]) => `${k}: ${v}`).join(" • ")
        : "No streamed events classified yet.";

    const hist = st.metrics_history || [];
    if (hist.length) {
        Plotly.newPlot("stPerfChart", [
            {
                x: hist.map((h) => `#${h.batch_num}`),
                y: hist.map((h) => h.throughput_eps),
                name: "Throughput (events/s)",
                type: "scatter",
                mode: "lines+markers",
                line: { color: "#10B981" },
            },
            {
                x: hist.map((h) => `#${h.batch_num}`),
                y: hist.map((h) => h.latency_ms),
                name: "Latency (ms)",
                yaxis: "y2",
                type: "scatter",
                mode: "lines",
                line: { color: "#7C5CFC" },
            },
        ], {
            ...PLOTLY_LAYOUT_BASE,
            yaxis: { ...PLOTLY_LAYOUT_BASE.yaxis, title: "Events / sec" },
            yaxis2: { title: "Latency (ms)", overlaying: "y", side: "right", showgrid: false },
            legend: { orientation: "h", y: -0.2 },
        }, { responsive: true, displayModeBar: false });
    } else {
        document.getElementById("stPerfChart").innerHTML = `<div class="skeleton">Waiting for micro-batch execution...</div>`;
    }

    const tbody = document.getElementById("stEventsBody");
    const evs = st.recent_events || [];
    tbody.innerHTML = evs.length
        ? evs.map((e) => `
            <tr>
                <td><code>${e.event_id}</code></td>
                <td>${e.source}</td>
                <td>${e.city_display}</td>
                <td>${(e.title || "").slice(0, 48)}</td>
                <td>${fmtINR(e.total_price_rupees)}</td>
                <td>${e.area_sqft ? Math.round(e.area_sqft) : "--"}</td>
                <td><span class="pill accent">${e.cluster_label}</span></td>
            </tr>
        `).join("")
        : `<tr><td colspan="7" class="skeleton">Start the micro-batch stream or submit a manual event to see live records.</td></tr>`;
}

/* ============================================================
   MODULE 4: MARKET EXPLORER
   ============================================================ */

async function loadMarketExplorer() {
    try {
        const data = await apiFetch("/api/market/overview");
        const cities = data.cities || [];

        const clSelect = document.getElementById("meFilterCluster");
        if (clSelect.options.length <= 1) {
            const clData = await apiFetch("/api/clusters");
            (clData.cluster_summary?.clusters || []).forEach((c) => {
                const opt = document.createElement("option");
                opt.value = c.label;
                opt.textContent = c.label;
                clSelect.appendChild(opt);
            });
        }

        const geoCities = cities.filter((c) => c.lat && c.lon);
        Plotly.newPlot("meMapChart", [{
            type: "scattergeo",
            lat: geoCities.map((c) => c.lat),
            lon: geoCities.map((c) => c.lon),
            text: geoCities.map((c) => `${c.city_display}<br>Props: ${fmtNum(c.properties)}<br>Avg: ${fmtINR(c.average_price)}`),
            marker: {
                size: geoCities.map((c) => Math.max(7, Math.min(28, Math.sqrt(c.properties) * 0.16))),
                color: geoCities.map((c) => c.average_price / 1e5),
                colorscale: "Purples",
                reversescale: true,
                colorbar: { title: "Avg (₹ Lac)" },
                line: { color: "#FFFFFF", width: 1 },
            },
            hoverinfo: "text",
        }], {
            ...PLOTLY_LAYOUT_BASE,
            margin: { t: 10, r: 10, b: 10, l: 10 },
            geo: {
                scope: "asia",
                center: { lat: 21.5, lon: 79.0 },
                projection: { scale: 3.8 },
                bgcolor: "rgba(0,0,0,0)",
                landcolor: "#F3F4F8",
                countrycolor: "#D1D5DB",
                lakecolor: "#FFFFFF",
                showland: true,
                showcountries: true,
            },
        }, { responsive: true, displayModeBar: false });

        const ppsfCities = cities.filter((c) => c.avg_price_per_sqft).slice(0, 15);
        Plotly.newPlot("meCityPpsfChart", [{
            x: ppsfCities.map((c) => c.avg_price_per_sqft),
            y: ppsfCities.map((c) => c.city_display),
            type: "bar",
            orientation: "h",
            marker: { color: "#2DD4BF" },
        }], {
            ...PLOTLY_LAYOUT_BASE,
            margin: { t: 14, r: 20, b: 40, l: 110 },
            xaxis: { ...PLOTLY_LAYOUT_BASE.xaxis, title: "Avg Price / Sqft (₹)" },
        }, { responsive: true, displayModeBar: false });

        const hist = data.price_histogram || [];
        Plotly.newPlot("meHistChart", [{
            x: hist.map((b) => `${(b.bin_start / 1e5).toFixed(0)}-${(b.bin_end / 1e5).toFixed(0)}L`),
            y: hist.map((b) => b.count),
            type: "bar",
            marker: { color: "#7C5CFC" },
        }], {
            ...PLOTLY_LAYOUT_BASE,
            xaxis: { ...PLOTLY_LAYOUT_BASE.xaxis, title: "Price Range (₹ Lac)" },
            yaxis: { ...PLOTLY_LAYOUT_BASE.yaxis, title: "Sampled Count" },
        }, { responsive: true, displayModeBar: false });

        const bhks = data.bhk_distribution || [];
        Plotly.newPlot("meBhkChart", [{
            x: bhks.map((b) => `${b.bhk} BHK`),
            y: bhks.map((b) => b.avg_price / 1e5),
            type: "bar",
            marker: { color: "#FBBF24" },
        }], {
            ...PLOTLY_LAYOUT_BASE,
            yaxis: { ...PLOTLY_LAYOUT_BASE.yaxis, title: "Avg Price (₹ Lac)" },
        }, { responsive: true, displayModeBar: false });

        loadPropertyTable(STATE.mePage);
    } catch (err) {
        showBanner(`Market Explorer error: ${err.message}`, true);
    }
}

async function loadPropertyTable(page = 1) {
    STATE.mePage = page;
    const params = new URLSearchParams({
        location: document.getElementById("meFilterLoc").value.trim(),
        cluster: document.getElementById("meFilterCluster").value,
        property_type: document.getElementById("meFilterType").value,
        min_price: document.getElementById("meFilterMin").value.trim(),
        max_price: document.getElementById("meFilterMax").value.trim(),
        sort_by: document.getElementById("meFilterSort").value,
        page: String(page),
        per_page: "15",
    });

    const tbody = document.getElementById("meTableBody");
    tbody.innerHTML = `<tr><td colspan="8" class="skeleton">Querying Spark RDD...</td></tr>`;
    try {
        const data = await apiFetch(`/api/market/properties?${params.toString()}`);
        document.getElementById("meTotalFound").textContent = `${fmtNum(data.total_results)} matches`;
        document.getElementById("mePageInfo").textContent = `Page ${data.page} of ${Math.max(1, data.total_pages)}`;
        document.getElementById("mePrevBtn").disabled = data.page <= 1;
        document.getElementById("meNextBtn").disabled = data.page >= data.total_pages;

        if (!data.properties.length) {
            tbody.innerHTML = `<tr><td colspan="8" class="skeleton">No matching properties found.</td></tr>`;
            return;
        }
        tbody.innerHTML = "";
        data.properties.forEach((p) => {
            const tr = document.createElement("tr");
            tr.className = "clickable-row";
            tr.innerHTML = `
                <td>${(p.title || "").slice(0, 52)}</td>
                <td>${p.city_display}</td>
                <td>${p.property_type}</td>
                <td>${p.bhk || "--"}</td>
                <td>${p.area_sqft ? fmtNum(Math.round(p.area_sqft)) : "--"}</td>
                <td>${p.price_per_sqft ? "₹" + fmtNum(Math.round(p.price_per_sqft)) : "--"}</td>
                <td><strong>${fmtINR(p.total_price_rupees)}</strong></td>
                <td><span class="pill accent">${p.cluster_label}</span></td>
            `;
            tr.onclick = () => openPropModal(p);
            tbody.appendChild(tr);
        });
    } catch (err) {
        tbody.innerHTML = `<tr><td colspan="8" class="skeleton">Error: ${err.message}</td></tr>`;
    }
}

async function openPropModal(prop) {
    document.getElementById("modalTitle").textContent = prop.title;
    document.getElementById("modalCity").textContent = `${prop.city_display} • ${prop.property_type} • ${prop.cluster_label}`;
    const body = document.getElementById("modalBody");
    body.innerHTML = `
        <div class="kpi-grid" style="margin-bottom:12px">
            <div class="kpi-card"><div class="kpi-label">Price</div><div class="kpi-value" style="font-size:18px">${fmtINR(prop.total_price_rupees)}</div></div>
            <div class="kpi-card"><div class="kpi-label">Area</div><div class="kpi-value" style="font-size:18px">${prop.area_sqft ? fmtNum(prop.area_sqft) + " sqft" : "--"}</div></div>
            <div class="kpi-card"><div class="kpi-label">Rate</div><div class="kpi-value" style="font-size:18px">${prop.price_per_sqft ? "₹" + fmtNum(prop.price_per_sqft) + "/sqft" : "--"}</div></div>
        </div>
        <p style="color:var(--text-muted); margin-bottom:12px;">
            BHK: ${prop.bhk || "--"} | Bathrooms: ${prop.bathrooms || "--"} | Furnishing: ${prop.furnishing} | Transaction: ${prop.transaction}
        </p>
        <div id="modalAffordBox" class="insight-item">Computing relative affordability against Spark RDD comparables...</div>
    `;
    document.getElementById("propModal").classList.add("open");

    if (prop.price_per_sqft && prop.city) {
        try {
            const res = await apiFetch("/api/market/affordability", {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify({ city: prop.city, price_per_sqft: prop.price_per_sqft, bhk: prop.bhk }),
            });
            const af = res.affordability;
            document.getElementById("modalAffordBox").innerHTML = af.sufficient_data
                ? `<div class="insight-cat">${af.assessment}</div><h4>${af.scope}</h4><p>${af.explanation}</p>`
                : `<div class="insight-cat">Notice</div><p>${af.message}</p>`;
        } catch (err) {
            document.getElementById("modalAffordBox").textContent = `Affordability check failed: ${err.message}`;
        }
    } else {
        document.getElementById("modalAffordBox").textContent = "Price/sqft unavailable for this record to run comparable analysis.";
    }
}

function closePropModal() {
    document.getElementById("propModal").classList.remove("open");
}

/* ============================================================
   MODULE 5: BIG DATA PERFORMANCE LAB
   ============================================================ */

async function loadPerformanceLab() {
    try {
        const data = await apiFetch("/api/lab/status");
        const sp = data.spark;
        document.getElementById("labSparkVer").textContent = `v${sp.spark_version}`;
        document.getElementById("labExecMode").textContent = sp.execution_mode;
        document.getElementById("labParallelism").textContent = sp.default_parallelism;
        const activeParts = sp.cached_rdds.map((r) => `${r.name}: ${r.partitions}p`).join(", ") || "None";
        document.getElementById("labPartitions").textContent = activeParts;
        document.getElementById("labCleanTime").textContent = data.cleaning_duration_sec ? `${data.cleaning_duration_sec} s` : "--";
        document.getElementById("labClusterTime").textContent = `Clustering: ${data.clustering_duration_sec || "--"} s`;

        const uiLink = document.getElementById("labUiLink");
        if (sp.spark_ui_url) {
            uiLink.href = sp.spark_ui_url;
            uiLink.textContent = sp.spark_ui_url;
        } else {
            uiLink.textContent = "Not exposed";
        }

        document.getElementById("labLineageBox").textContent =
            data.clustered_lineage || data.cleaned_lineage || "Lineage not yet materialized.";

        const hist = data.benchmark_history || [];
        if (hist.length) {
            renderBenchmarkCharts(hist[0]);
        } else {
            document.getElementById("labBenchChart").innerHTML = `<div class="skeleton">Click "Run Benchmark" to measure Python vs Spark RDD execution.</div>`;
            document.getElementById("labPartChart").innerHTML = `<div class="skeleton">Partition distribution will appear after benchmark run.</div>`;
        }
    } catch (err) {
        showBanner(`Performance Lab error: ${err.message}`, true);
    }
}

function renderBenchmarkCharts(b) {
    const noteEl = document.getElementById("labBenchNote");
    noteEl.style.display = "block";
    noteEl.innerHTML = `<div class="insight-cat">${b.dataset_label} (${b.partitions} Partitions)</div><p>${b.observation}</p>`;

    Plotly.newPlot("labBenchChart", [{
        x: ["Python Sequential", "Spark RDD Uncached", "Spark RDD Cached"],
        y: [b.python_ms, b.spark_uncached_ms, b.spark_cached_ms],
        type: "bar",
        marker: { color: ["#FBBF24", "#7C5CFC", "#2DD4BF"] },
        text: [`${b.python_ms} ms`, `${b.spark_uncached_ms} ms`, `${b.spark_cached_ms} ms`],
        textposition: "auto",
    }], {
        ...PLOTLY_LAYOUT_BASE,
        yaxis: { ...PLOTLY_LAYOUT_BASE.yaxis, title: "Execution Time (ms)" },
    }, { responsive: true, displayModeBar: false });

    const parts = b.records_per_partition || [];
    Plotly.newPlot("labPartChart", [{
        x: parts.map((_, i) => `Partition ${i}`),
        y: parts,
        type: "bar",
        marker: { color: "#7C5CFC" },
    }], {
        ...PLOTLY_LAYOUT_BASE,
        yaxis: { ...PLOTLY_LAYOUT_BASE.yaxis, title: "Records per Partition" },
    }, { responsive: true, displayModeBar: false });
}

/* ============================================================
   MODULE 6: DATA MANAGEMENT & REPORTS
   ============================================================ */

async function loadDataManagement() {
    try {
        const data = await apiFetch("/api/data/summary");
        const q = data.quality || {};
        document.getElementById("dmSourceInfo").textContent =
            `Active dataset: ${data.pipeline.active_dataset} • ${data.pipeline.source_label}`;

        document.getElementById("dmQualityMetrics").innerHTML = `
            <div class="kpi-card"><div class="kpi-label">Original Records</div><div class="kpi-value" style="font-size:20px">${fmtNum(q.original_records)}</div></div>
            <div class="kpi-card"><div class="kpi-label">Cleaned Retained</div><div class="kpi-value" style="font-size:20px; color:var(--success)">${fmtNum(q.cleaned_records)}</div><div class="kpi-sub">${q.retention_pct || 0}% retention</div></div>
            <div class="kpi-card"><div class="kpi-label">Invalid Removed</div><div class="kpi-value" style="font-size:20px; color:var(--warning)">${fmtNum(q.invalid_records)}</div></div>
            <div class="kpi-card"><div class="kpi-label">Duplicates Removed</div><div class="kpi-value" style="font-size:20px; color:var(--accent)">${fmtNum(q.duplicate_records)}</div></div>
        `;

        const miss = (q.missing_values || []).filter((m) => m.missing_count > 0);
        Plotly.newPlot("dmMissingChart", [{
            x: miss.map((m) => m.missing_pct),
            y: miss.map((m) => m.column),
            type: "bar",
            orientation: "h",
            marker: { color: "#FBBF24" },
        }], {
            ...PLOTLY_LAYOUT_BASE,
            margin: { t: 10, r: 20, b: 36, l: 130 },
            xaxis: { ...PLOTLY_LAYOUT_BASE.xaxis, title: "Missing (%)" },
        }, { responsive: true, displayModeBar: false });

        const prev = data.preview || {};
        const cols = (prev.columns || []).slice(0, 8);
        const thead = document.querySelector("#dmPreviewTable thead");
        const tbody = document.querySelector("#dmPreviewTable tbody");
        thead.innerHTML = `<tr>${cols.map((c) => `<th>${c}</th>`).join("")}</tr>`;
        tbody.innerHTML = (prev.rows || []).map((r) => `
            <tr>${cols.map((c) => `<td>${String(r[c] || "").slice(0, 35)}</td>`).join("")}</tr>
        `).join("");
    } catch (err) {
        showBanner(`Data Management error: ${err.message}`, true);
    }
}

/* ============================================================
   HELPERS & EVENT LISTENERS
   ============================================================ */

function setProcessBar(mode, title, sub, stateLabel) {
    const bar = document.getElementById("processHeroBar");
    const spinner = document.getElementById("processSpinner");
    const pulse = document.getElementById("processPulse");
    const pill = document.getElementById("processStatePill");
    if (!bar) return;

    bar.classList.remove("running", "ready", "error");
    bar.classList.add(mode);

    if (mode === "running") {
        spinner.style.display = "block";
        pulse.style.display = "none";
        pill.className = "pill accent pill-lg";
    } else if (mode === "error") {
        spinner.style.display = "none";
        pulse.style.display = "none";
        pill.className = "pill danger pill-lg";
    } else {
        spinner.style.display = "none";
        pulse.style.display = "block";
        pill.className = "pill success pill-lg";
    }

    document.getElementById("processTitle").textContent = title;
    document.getElementById("processSub").textContent = sub;
    pill.textContent = stateLabel;
}

function updateTopbarStatus(pipeline, spark) {
    const pBadge = document.getElementById("pipelineBadge");
    pBadge.textContent = `● Pipeline: ${pipeline.status}`;
    pBadge.className = `pill pill-lg ${pipeline.status === "READY" ? "success" : pipeline.status === "ERROR" ? "danger" : "warning"}`;

    const dot = document.getElementById("sparkDot");
    dot.className = `dot ${spark.active ? "online" : "error"}`;
    document.getElementById("sidebarSparkStatus").textContent = `Spark v${spark.spark_version}`;
    document.getElementById("sparkModeBadge").textContent = spark.is_local_mode ? `Spark (${spark.default_parallelism} cores)` : "Spark Cluster";

    if (pipeline.status === "RUNNING" || pipeline.status === "IDLE") {
        setProcessBar(
            "running",
            `Spark RDD Pipeline Running — ${pipeline.stage}`,
            `Processing ${pipeline.active_dataset} across ${spark.default_parallelism} parallel cores...`,
            "RUNNING"
        );
    } else if (pipeline.status === "ERROR") {
        setProcessBar(
            "error",
            "Spark Pipeline Error",
            pipeline.last_error || "An error occurred during Spark processing.",
            "ERROR"
        );
    } else {
        setProcessBar(
            "ready",
            `Apache Spark v${spark.spark_version} Active — ${pipeline.active_dataset}`,
            `${spark.execution_mode} • ${spark.cached_rdds.length} cached RDDs in memory`,
            "ENGINE READY"
        );
    }
}

function schedulePipelinePoll() {
    if (STATE.pollTimer) return;
    STATE.pollTimer = setInterval(async () => {
        try {
            const h = await apiFetch("/api/health");
            updateTopbarStatus(h.pipeline, h.spark);
            if (h.pipeline.status === "READY") {
                clearInterval(STATE.pollTimer);
                STATE.pollTimer = null;
                hideBanner();
                refreshActiveModule();
            } else if (h.pipeline.status === "ERROR") {
                clearInterval(STATE.pollTimer);
                STATE.pollTimer = null;
                showBanner(`Pipeline failed: ${h.pipeline.last_error}`, true);
            } else {
                showBanner(`Spark pipeline is ${h.pipeline.status}: ${h.pipeline.stage}`);
            }
        } catch (_) {}
    }, 2000);
}

document.addEventListener("DOMContentLoaded", () => {
    document.querySelectorAll(".nav-btn").forEach((btn) => {
        btn.addEventListener("click", () => switchModule(btn.dataset.module));
    });

    document.getElementById("toggleSidebarBtn").addEventListener("click", () => {
        document.getElementById("sidebar").classList.toggle("expanded");
    });

    document.getElementById("refreshAllBtn").addEventListener("click", refreshActiveModule);

    document.getElementById("fullscreenBtn").addEventListener("click", () => {
        if (!document.fullscreenElement) document.documentElement.requestFullscreen();
        else document.exitFullscreen();
    });

    // Quick search in topbar jumps to Market Explorer filtered by city
    document.getElementById("quickSearchInput").addEventListener("keydown", (e) => {
        if (e.key === "Enter") {
            filterExplorerByCity(e.target.value.trim());
        }
    });

    document.getElementById("retrainClusterBtn").addEventListener("click", async () => {
        const btn = document.getElementById("retrainClusterBtn");
        const k = document.getElementById("clusterKSelect").value;
        btn.disabled = true;
        btn.textContent = "Training in Spark...";
        setProcessBar("running", `Retraining Spark MLlib K-Means (K = ${k})...`, "Running k-means|| iterations across cached normalized vector RDD", "TRAINING K-MEANS");
        try {
            await apiFetch("/api/clusters/train", {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify({ k: Number(k) }),
            });
            await loadClustering();
            const h = await apiFetch("/api/health");
            updateTopbarStatus(h.pipeline, h.spark);
        } catch (err) {
            showBanner(`Retrain failed: ${err.message}`, true);
        } finally {
            btn.disabled = false;
            btn.textContent = "Retrain K-Means";
        }
    });

    document.getElementById("runElbowBtn").addEventListener("click", async () => {
        const btn = document.getElementById("runElbowBtn");
        btn.disabled = true;
        btn.textContent = "Computing K=2..7...";
        setProcessBar("running", "Computing Elbow Method Curve (K = 2 to 7)...", "Training 6 Spark MLlib K-Means models to evaluate WSSSE", "COMPUTING ELBOW");
        try {
            const res = await apiFetch("/api/clusters/elbow", { method: "POST" });
            renderElbowChart(res.elbow);
            const h = await apiFetch("/api/health");
            updateTopbarStatus(h.pipeline, h.spark);
        } catch (err) {
            showBanner(`Elbow analysis failed: ${err.message}`, true);
        } finally {
            btn.disabled = false;
            btn.textContent = "Compute Elbow Curve";
        }
    });

    document.getElementById("wiPredictBtn").addEventListener("click", async () => {
        const box = document.getElementById("wiResultBox");
        box.style.display = "block";
        box.innerHTML = "Classifying with trained K-Means centroids...";
        try {
            const res = await apiFetch("/api/clusters/predict", {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify({
                    city: document.getElementById("wiCity").value,
                    total_price_rupees: document.getElementById("wiPrice").value,
                    area_sqft: document.getElementById("wiArea").value,
                    bhk: document.getElementById("wiBhk").value,
                    bathrooms: document.getElementById("wiBath").value,
                }),
            });
            const p = res.prediction;
            const af = res.affordability;
            box.innerHTML = `
                <div class="insight-cat">Predicted Segment: ${p.cluster_label} (Cluster ${p.cluster_id})</div>
                <h4>Computed Rate: ₹${fmtNum(Math.round(p.computed_price_per_sqft))}/sqft • Centroid Distance: ${p.distance_to_centroid}</h4>
                <p>
                    ${p.cluster_averages ? `Cluster Avg Price: ${fmtINR(p.cluster_averages.avg_price)} • Cluster Avg Area: ${Math.round(p.cluster_averages.avg_area || 0)} sqft.` : ""}
                    ${af && af.sufficient_data ? `<br><strong>${af.assessment}:</strong> ${af.explanation}` : af ? `<br>${af.message}` : ""}
                </p>
            `;
        } catch (err) {
            box.innerHTML = `<span style="color:var(--danger)">Error: ${err.message}</span>`;
        }
    });

    document.getElementById("stStartBtn").addEventListener("click", async () => {
        const res = await apiFetch("/api/stream/start", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
                source_mode: document.getElementById("stSourceSelect").value,
                speed: Number(document.getElementById("stSpeedRange").value),
            }),
        });
        renderStreamState(res.stream);
        loadStreaming();
    });
    document.getElementById("stPauseBtn").addEventListener("click", async () => {
        renderStreamState((await apiFetch("/api/stream/pause", { method: "POST" })).stream);
    });
    document.getElementById("stResumeBtn").addEventListener("click", async () => {
        renderStreamState((await apiFetch("/api/stream/resume", { method: "POST" })).stream);
    });
    document.getElementById("stStopBtn").addEventListener("click", async () => {
        renderStreamState((await apiFetch("/api/stream/stop", { method: "POST" })).stream);
    });
    document.getElementById("stResetBtn").addEventListener("click", async () => {
        renderStreamState((await apiFetch("/api/stream/reset", { method: "POST" })).stream);
    });
    document.getElementById("stSpeedRange").addEventListener("input", async (e) => {
        document.getElementById("stSpeedVal").textContent = e.target.value;
        await apiFetch("/api/stream/speed", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ speed: Number(e.target.value) }),
        });
    });
    document.getElementById("manSubmitBtn").addEventListener("click", async () => {
        try {
            const res = await apiFetch("/api/stream/submit", {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify({
                    city: document.getElementById("manCity").value,
                    total_price_rupees: document.getElementById("manPrice").value,
                    area_sqft: document.getElementById("manArea").value,
                    bhk: document.getElementById("manBhk").value,
                }),
            });
            renderStreamState(res.status);
        } catch (err) {
            showBanner(`Manual submit failed: ${err.message}`, true);
        }
    });

    document.getElementById("meSearchBtn").addEventListener("click", () => loadPropertyTable(1));
    document.getElementById("meResetBtn").addEventListener("click", () => {
        document.getElementById("meFilterLoc").value = "";
        document.getElementById("meFilterCluster").value = "";
        document.getElementById("meFilterType").value = "";
        document.getElementById("meFilterMin").value = "";
        document.getElementById("meFilterMax").value = "";
        loadPropertyTable(1);
    });
    document.getElementById("mePrevBtn").addEventListener("click", () => loadPropertyTable(STATE.mePage - 1));
    document.getElementById("meNextBtn").addEventListener("click", () => loadPropertyTable(STATE.mePage + 1));

    document.getElementById("runBenchBtn").addEventListener("click", async () => {
        const btn = document.getElementById("runBenchBtn");
        const size = Number(document.getElementById("benchSizeSelect").value);
        const parts = Number(document.getElementById("benchPartSelect").value);
        btn.disabled = true;
        btn.textContent = "Running Benchmark...";
        setProcessBar("running", `Running Performance Benchmark (${fmtNum(size)} records, ${parts} partitions)...`, "Comparing Python Sequential vs Spark Uncached vs Spark Cached", "BENCHMARKING");
        try {
            const res = await apiFetch("/api/lab/run-benchmark", {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify({
                    dataset_size: size,
                    partitions: parts,
                }),
            });
            renderBenchmarkCharts(res.result);
            const h = await apiFetch("/api/health");
            updateTopbarStatus(h.pipeline, h.spark);
        } catch (err) {
            showBanner(`Benchmark failed: ${err.message}`, true);
        } finally {
            btn.disabled = false;
            btn.textContent = "Run Benchmark";
        }
    });

    document.getElementById("dmUploadBtn").addEventListener("click", async () => {
        const fileInput = document.getElementById("dmFileInput");
        if (!fileInput.files.length) return showBanner("Please select a .csv file first.", true);
        const fd = new FormData();
        fd.append("file", fileInput.files[0]);
        try {
            await apiFetch("/api/data/upload", { method: "POST", body: fd });
            showBanner("Dataset uploaded and validated. Spark RDD pipeline running...");
            schedulePipelinePoll();
        } catch (err) {
            showBanner(`Upload error: ${err.message}`, true);
        }
    });
    document.getElementById("dmReprocessDefaultBtn").addEventListener("click", async () => {
        await apiFetch("/api/data/reprocess", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ use_default: true }),
        });
        showBanner("Reprocessing full historical dataset via Spark RDDs...");
        schedulePipelinePoll();
    });
    document.getElementById("dmReprocessSampleBtn").addEventListener("click", async () => {
        await apiFetch("/api/data/reprocess", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ use_sample: true }),
        });
        showBanner("Loading deterministic 2,500-row sample dataset via Spark RDDs...");
        schedulePipelinePoll();
    });

    if (window.location.hash === "#market-explorer") {
        switchModule("market-explorer");
    } else {
        loadCommandCenter();
    }
});
