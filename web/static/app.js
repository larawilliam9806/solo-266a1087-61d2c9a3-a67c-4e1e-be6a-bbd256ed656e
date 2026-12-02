const $ = (id) => document.getElementById(id);

async function api(path, options = {}) {
  const resp = await fetch(path, {
    headers: { "Content-Type": "application/json" },
    ...options,
  });
  const text = await resp.text();
  const data = text ? JSON.parse(text) : {};
  if (!resp.ok) {
    throw new Error(data.detail || `HTTP ${resp.status}`);
  }
  return data;
}

function pct(x) {
  return x === null || x === undefined ? "—" : (x * 100).toFixed(2) + "%";
}

function fmtTime(iso) {
  return iso ? iso.replace("T", " ").replace(/\..*$/, "") : "—";
}

// ---------------- 取样 ----------------
async function refreshSampler() {
  const s = await api("/api/sampler");
  const el = $("sampler-state");
  if (s.running) {
    el.textContent = `取样中（每 ${s.interval_seconds}s）`;
    el.className = "pill ok";
  } else {
    el.textContent = "未启动";
    el.className = "pill";
  }
}

$("btn-start").onclick = async () => {
  await api("/api/sampler/start", {
    method: "POST",
    body: JSON.stringify({ interval_seconds: Number($("interval").value) }),
  });
  await refreshSampler();
  await refreshRounds();
};

$("btn-stop").onclick = async () => {
  await api("/api/sampler/stop", { method: "POST" });
  await refreshSampler();
};

$("btn-scrape").onclick = async () => {
  await api("/api/scrape", { method: "POST" });
  await refreshRounds();
  await refreshInstances();
};

// ---------------- 批量样例流量 ----------------
function newBatchId() {
  // 与后端同构的批次号，便于值班员复制补查
  return "batch-" + Math.random().toString(16).slice(2, 14);
}

// 按实例累计的实际跨容器 HTTP 调用总数（发单 + 补查）
const httpCallTotals = {};

function addHttpCalls(batches) {
  for (const b of batches) {
    httpCallTotals[b.instance_id] =
      (httpCallTotals[b.instance_id] || 0) + (b.http_calls || 0);
  }
}

function statusBadge(status) {
  const map = {
    completed: ['ok', '已完成'],
    running: ['warn', '执行中'],
    accepted: ['warn', '已接单'],
    submitting: ['warn', '应答丢失，补查中'],
    unknown: ['bad', '结果未知'],
    error: ['bad', '提交失败'],
  };
  const [cls, text] = map[status] || ['', status];
  return `<span class="pill ${cls}">${text}</span>`;
}

function renderBatchLine(b) {
  const totalCalls = httpCallTotals[b.instance_id] || b.http_calls || 0;
  const durations = Array.isArray(b.durations_seconds)
    ? b.durations_seconds.length
    : 0;
  return `<div class="batch-line">
    <strong>${b.instance_id}</strong> ${statusBadge(b.status)}
    <span class="muted">批次 ${b.batch_id} · 完成 ${b.completed ?? "—"}/${b.total ?? "—"}
    · 失败 ${b.failed ?? 0} · 已记账样本 ${durations}
    · 本次调用 ${b.http_calls ?? 0} 次 · 累计调用 ${totalCalls} 次</span>
    ${b.error ? `<div class="muted warn-text">${b.error}</div>` : ""}
  </div>`;
}

$("btn-new-batch").onclick = () => {
  $("traffic-batch-id").value = newBatchId();
};
$("traffic-batch-id").value = newBatchId();

$("btn-traffic").onclick = async () => {
  const body = {
    instance_id: $("traffic-target").value || null,
    count: Number($("traffic-count").value),
    latency_ms: $("traffic-delay").value === "" ? null : Number($("traffic-delay").value),
    batch_id: $("traffic-batch-id").value.trim() || null,
    simulate_lost: $("traffic-simulate-lost").checked,
  };
  const lost = body.simulate_lost;
  $("traffic-result").textContent = lost
    ? "已提交（模拟应答丢失，等待超时后可凭批次号补查）…"
    : "批量发单中…";
  try {
    const r = await api("/api/sample-request", {
      method: "POST",
      body: JSON.stringify(body),
    });
    addHttpCalls(r.batches);
    // 把批次号带到补查框，方便应答丢失后直接补查
    const firstId = r.batches[0]?.batch_id;
    if (firstId) $("query-batch-id").value = firstId;
    $("traffic-result").innerHTML =
      r.batches.map(renderBatchLine).join("") +
      `<div class="muted">本批发单+补查实际 HTTP 调用总数：<strong>${r.total_http_calls}</strong> 次
      （${r.batches.length} 台实例，每台 ${body.count} 条）</div>`;
  } catch (e) {
    $("traffic-result").textContent = "失败: " + e.message;
  }
};

$("btn-query-batch").onclick = async () => {
  const batchId = $("query-batch-id").value.trim();
  if (!batchId) {
    $("query-result").textContent = "请先填写要补查的批次号";
    return;
  }
  $("query-result").textContent = "补查中…";
  try {
    const r = await api("/api/batch-status", {
      method: "POST",
      body: JSON.stringify({
        batch_id: batchId,
        instance_id: $("query-target").value || null,
        wait_seconds: 10,
      }),
    });
    addHttpCalls(r.results);
    $("query-result").innerHTML = r.results
      .map((b) => {
        if (b.status === "unknown") {
          return `<div class="batch-line"><strong>${b.instance_id}</strong>
            ${statusBadge("unknown")}
            <span class="muted">批次 ${b.batch_id} · ${b.error || "查无此批次，结果未知"}</span></div>`;
        }
        return renderBatchLine(b);
      })
      .join("");
  } catch (e) {
    $("query-result").textContent = "补查失败: " + e.message;
  }
};

// ---------------- 实例与故障 ----------------
async function refreshInstances() {
  const data = await api("/api/instances");
  $("instances").innerHTML = data.instances
    .map((i) => {
      const reach = i.reachable
        ? '<span class="pill ok">可达</span>'
        : '<span class="pill bad">不可达</span>';
      const fault =
        i.reachable && (i.pending_timeouts || i.pending_errors)
          ? `<span class="pill warn">待发故障: 超时×${i.pending_timeouts} 500×${i.pending_errors}</span>`
          : "";
      const layout = i.layout ? `布局 ${i.layout}` : "—";
      return `<div class="instance-line"><strong>${i.instance_id}</strong> ${reach}
        <span class="muted">${i.base_url} · ${layout} · 重启 ${i.restarts ?? "—"} 次</span> ${fault}</div>`;
    })
    .join("");
}

async function control(path, body) {
  try {
    await api(path, { method: "POST", body: JSON.stringify(body) });
  } catch (e) {
    alert("操作失败: " + e.message);
  }
  await refreshInstances();
}

$("btn-restart-v1").onclick = () =>
  control("/api/control/restart", {
    instance_id: $("fault-instance").value,
    bucket_layout: "v1",
  });
$("btn-restart-v2").onclick = () =>
  control("/api/control/restart", {
    instance_id: $("fault-instance").value,
    bucket_layout: "v2",
  });
$("btn-fault-timeout").onclick = () =>
  control("/api/control/timeout", {
    instance_id: $("fault-instance").value,
    mode: "timeout",
    count: 1,
  });
$("btn-fault-500").onclick = () =>
  control("/api/control/timeout", {
    instance_id: $("fault-instance").value,
    mode: "error500",
    count: 1,
  });
$("btn-refresh-instances").onclick = refreshInstances;

// ---------------- 轮次 ----------------
async function refreshRounds() {
  const data = await api("/api/rounds");
  const tbody = document.querySelector("#rounds-table tbody");
  tbody.innerHTML =
    data.rounds
      .map((r) => {
        const badge = r.valid
          ? '<span class="pill ok">采齐</span>'
          : '<span class="pill bad">证据不足</span>';
        const detail = r.instances
          .map((i) => {
            if (!i.ok) return `${i.instance_id}:抓取失败`;
            if (i.restarted) return `${i.instance_id}:重启/换桶`;
            return `${i.instance_id}:OK(count=${i.snapshot.sample_count})`;
          })
          .join("　");
        return `<tr><td>${r.round_id}</td><td>${fmtTime(r.finished_at)}</td>
          <td>${badge}</td><td>${r.invalid_reason || detail}</td></tr>`;
      })
      .join("") || '<tr><td colspan="4" class="muted">尚无抓取轮次</td></tr>';

  const select = $("eval-round");
  const previous = select.value;
  select.innerHTML = data.rounds
    .map((r) => {
      const tag = r.valid ? "" : "（证据不足）";
      return `<option value="${r.round_id}" ${
        String(r.round_id) === String(data.last_valid_round_id) ? "selected" : ""
      }>第 ${r.round_id} 轮${tag}</option>`;
    })
    .join("");
  if (previous && [...select.options].some((o) => o.value === previous)) {
    select.value = previous;
  }
}

// ---------------- 判定 ----------------
async function evaluate() {
  const body = {
    round_id: Number($("eval-round").value) || null,
    threshold_ms: Number($("eval-threshold").value),
    target_percent: Number($("eval-target").value),
  };
  const box = $("verdict");
  const detail = $("verdict-detail");
  box.classList.remove("hidden", "ok", "bad", "warn");
  try {
    const v = await api("/api/evaluate", {
      method: "POST",
      body: JSON.stringify(body),
    });
    box.classList.add(
      v.status === "go" ? "ok" : v.status === "pause" ? "bad" : "warn"
    );
    box.innerHTML = `<strong>${v.status_text}</strong> <span class="muted">（第 ${v.round_id} 轮）</span><div>${v.reason}</div>`;

    if (v.status === "inconclusive") {
      detail.innerHTML = `<p class="muted">该轮次无法给出比例区间：${v.reason}</p>`;
      return;
    }
    const rows = v.per_instance
      .map(
        (p) => `<tr><td>${p.instance_id}</td><td>${p.delta_total}</td>
        <td>${p.definite_pass}</td><td>${p.possible_pass}</td></tr>`
      )
      .join("");
    detail.innerHTML = `
      <table class="detail-table">
        <thead><tr><th>实例</th><th>窗口新增请求</th><th>必然达标(下界)</th><th>可能达标(上界)</th></tr></thead>
        <tbody>${rows}</tbody>
      </table>
      <p>全站新增 <strong>${v.total_new}</strong> 个请求；
      达标数区间 [${v.definite_pass}, ${v.possible_pass}]；
      达标比例区间 <strong>[${pct(v.lower_ratio)}, ${pct(v.upper_ratio)}]</strong>；
      目标 ${pct(v.target_ratio)}。</p>`;
  } catch (e) {
    // 404/409 等属于"没有可判证据"，统一呈现为证据不足而非弹窗
    box.classList.add("warn");
    box.classList.remove("hidden");
    box.innerHTML = `<strong>证据不足</strong><div>${e.message}</div>`;
    detail.innerHTML = "";
  }
}

$("btn-evaluate").onclick = evaluate;

// 门槛/目标变化即自动试算（纯本地计算，不触发抓取）
$("eval-threshold").onchange = evaluate;
$("eval-target").onchange = evaluate;
$("eval-round").onchange = evaluate;

// ---------------- 轮询刷新 ----------------
async function tick() {
  try {
    await Promise.all([refreshSampler(), refreshRounds(), refreshInstances()]);
  } catch (e) {
    console.error(e);
  }
}
tick();
setInterval(tick, 3000);
