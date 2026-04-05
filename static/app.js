const state = {
  token: null,
  role: null,
  name: null,
  bootstrap: null,
  socket: null,
  reconnectTimer: null,
  staleTimer: null,
  current: null,      // текущий отображаемый payload (live или replay)
  livePayload: null,  // последний live-пакет, не перезаписывается в replay
  history: null,
  replay: false,
  replayWindow: 15,
  replayTo: null,
  dark: false,
  lastDataTs: null,
};

// Экспоненциальный backoff для переподключения WebSocket
let _reconnectDelay = 1000;
const _RECONNECT_MAX = 30000;

const metricKeys = [
  "speed",
  "engine_temp",
  "oil_pressure",
  "traction_current",
  "vibration",
  "fuel_level",
];

const chartGroups = {
  main: ["engine_temp", "coolant_temp", "oil_pressure", "brake_line_pressure"],
  secondary: ["traction_current", "speed", "vibration", "traction_efficiency"],
};

const el = (id) => document.getElementById(id);

const roleLabel = (role) => {
  if (role === "admin") return "администратор";
  if (role === "viewer") return "наблюдатель";
  return role;
};

const severityLabel = (severity) => {
  if (severity === "CRIT") return "КРИТИЧНО";
  if (severity === "WARN") return "ВНИМАНИЕ";
  if (severity === "INFO") return "ИНФО";
  return severity;
};

function setConnection(text, ok = false, stale = false) {
  const pill = el("connection-pill");
  pill.style.color = stale ? "var(--warn)" : ok ? "var(--brand)" : "var(--crit)";
  pill.innerHTML = `<span class="conn-dot"></span>${text}`;
}

function startStaleWatcher() {
  clearInterval(state.staleTimer);
  state.staleTimer = setInterval(() => {
    if (!state.token || state.replay || !state.lastDataTs) return;
    const age = Math.round((Date.now() - state.lastDataTs) / 1000);
    if (age >= 5) {
      setConnection(`Нет данных ${age}с`, false, true);
    }
  }, 2000);
}

function authUrl(path, params = {}) {
  const url = new URL(path, window.location.origin);
  Object.entries(params).forEach(([key, value]) => {
    if (value !== undefined && value !== null) url.searchParams.set(key, value);
  });
  return url.toString();
}

async function api(path, options = {}) {
  const url = typeof path === "string" ? path : authUrl(path.path, path.params);
  const headers = { "Content-Type": "application/json", ...(options.headers || {}) };
  if (state.token) headers["Authorization"] = `Bearer ${state.token}`;
  const response = await fetch(url, { headers, ...options });
  if (response.status === 401) {
    // Токен истёк или недействителен — принудительный выход
    doLogout(false);
    return;
  }
  if (!response.ok) throw new Error(await response.text());
  const contentType = response.headers.get("content-type") || "";
  if (contentType.includes("application/json")) return response.json();
  return response.blob();
}

async function doLogout(callApi = true) {
  if (callApi && state.token) {
    try {
      await fetch(authUrl("/api/logout"), { method: "POST" });
    } catch { /* no-op */ }
  }
  state.token = null;
  state.role = null;
  state.name = null;
  if (state.socket) { state.socket.close(); state.socket = null; }
  clearInterval(state.staleTimer);
  clearTimeout(state.reconnectTimer);
  el("dashboard-view").classList.add("hidden");
  el("login-view").classList.remove("hidden");
}

function renderLoginHints(_hints) {
  // Учётные данные демо-стенда намеренно не показываются в UI.
  // Используйте: admin / admin123 или viewer / viewer123 (из README).
}

function polarArc(score) {
  const radius = 90;
  const angle = Math.PI * (1 - score / 100);
  const x = 110 + radius * Math.cos(angle);
  const y = 140 - radius * Math.sin(angle);
  return `M 20 140 A 90 90 0 ${score > 50 ? 1 : 0} 1 ${x.toFixed(2)} ${y.toFixed(2)}`;
}

function healthColor(score) {
  if (score >= 75) return "var(--brand)";
  if (score >= 45) return "var(--warn)";
  return "var(--crit)";
}

function renderHero(payload) {
  el("health-score").textContent = payload.healthIndex;
  el("health-state").textContent = payload.healthState;
  const path = el("gauge-value");
  path.setAttribute("d", polarArc(payload.healthIndex));
  path.style.stroke = healthColor(payload.healthIndex);
  el("mode-pill").textContent = state.replay ? "REPLAY" : "LIVE";
  // Последнее обновление
  const upd = el("last-update");
  if (upd) upd.textContent = `обновлено ${new Date(payload.ts).toLocaleTimeString()}`;
  // Аварийный режим — подсветка кнопки
  const sbtn = el("scenario-btn");
  if (sbtn) {
    sbtn.textContent = payload.emergencyMode ? "Снять аварию" : "Аварийный сценарий";
    sbtn.style.color = payload.emergencyMode ? "var(--crit)" : "";
    sbtn.style.borderColor = payload.emergencyMode ? "var(--crit)" : "";
  }
  // Визуальное усиление аварийного/предупреждающего режима
  const hero = document.querySelector(".hero");
  if (hero) {
    hero.classList.toggle("state-crit", payload.healthIndex < 45);
    hero.classList.toggle("state-warn", payload.healthIndex >= 45 && payload.healthIndex < 75);
    hero.classList.remove(payload.healthIndex < 45 ? "state-warn" : "state-crit");
  }

  const totalImpact = payload.topFactors.reduce((s, f) => s + f.impact, 0) || 1;
  el("top-factors").innerHTML = payload.topFactors
    .map((factor) => {
      const pct = Math.round((factor.impact / totalImpact) * 100);
      return `
        <div class="factor">
          <div class="factor-header-row">
            <strong>${factor.label}</strong>
            <span class="factor-pct">${pct}% деградации</span>
          </div>
          <div class="muted factor-val">${factor.value} ${factor.unit} &nbsp;·&nbsp; score ${(factor.score * 100).toFixed(0)}/100</div>
          <div class="bar"><span style="width:${Math.min(100, pct)}%"></span></div>
        </div>
      `;
    })
    .join("");
}

function renderAlerts(payload) {
  const alerts = payload.alerts || [];
  el("alert-count").textContent = `${alerts.length} активных`;
  el("alerts").innerHTML =
    alerts.length === 0
      ? `<div class="alert"><strong>Активных предупреждений нет.</strong><div class="muted">Система работает в допустимом диапазоне.</div></div>`
      : alerts
          .map(
            (alert) => `
            <div class="alert" data-severity="${alert.severity}">
              <div><strong>[${severityLabel(alert.severity)}] ${alert.message}</strong></div>
              <div class="muted">${alert.value} ${alert.unit} в ${new Date(alert.ts).toLocaleTimeString()}</div>
              <div>${alert.recommendation}</div>
            </div>
          `
          )
          .join("");

  // Агрегированные рекомендации (topActions)
  const actions = payload.topActions || [];
  const actionsEl = el("top-actions-list");
  if (actionsEl) {
    actionsEl.innerHTML = actions.length === 0
      ? ""
      : `<div class="actions-header muted">Предписания</div>` +
        actions.map((a, i) =>
          `<div class="action-item"><span class="action-num">${i + 1}</span><span>${a}</span></div>`
        ).join("");
  }
}

function renderMetrics(payload) {
  const parameters = new Map(state.bootstrap.parameters.map((item) => [item.key, item]));
  el("metric-cards").innerHTML = metricKeys
    .map((key) => {
      const config = parameters.get(key);
      const value = payload.values[key];
      return `
        <div class="metric-card">
          <div class="muted">${config.label}</div>
          <div class="metric-value">${Number(value).toFixed(config.unit === "%" ? 1 : 2)}</div>
          <div>${config.unit}</div>
        </div>
      `;
    })
    .join("");
}

const ROUTE_ZONES = [
  { left: "28%", width: "14%", type: "slow",    label: "40 км/ч", title: "Ограничение скорости 40 км/ч — перегон" },
  { left: "58%", width: "10%", type: "danger",  label: "⚠ зона",  title: "Опасный участок — особый контроль" },
  { left: "83%", width: "6%",  type: "service", label: "ТО",       title: "Сервисная зона — плановое обслуживание" },
];

function renderRoute(payload) {
  const position = Math.max(8, Math.min(92, ((payload.locomotive.positionKm - 110) / 10) * 100));
  const zonesHtml = ROUTE_ZONES.map((z) =>
    `<div class="route-zone route-zone--${z.type}" style="left:${z.left};width:${z.width}" title="${z.title}"></div>
     <div class="route-zone-label" style="left:${z.left}">${z.label}</div>`
  ).join("");
  el("route-map").innerHTML = `
    <div class="route-line"></div>
    ${zonesHtml}
    <div class="route-stop" style="left:18%"></div>
    <div class="route-stop" style="left:46%"></div>
    <div class="route-stop" style="left:78%"></div>
    <div class="route-train" style="left:${position}%"></div>
  `;
  el("route-stats").innerHTML = `
    <div>${payload.locomotive.route}</div>
    <div>${payload.locomotive.segment}</div>
    <div>Позиция ${payload.locomotive.positionKm} км | Режим нагрузки: ${payload.burstMode ? "x10 включен" : "нормальный"}</div>
  `;
}

function pathFromSeries(points, min, max, _color, width, height) {
  if (!points.length) return "";
  return points
    .map((point, index) => {
      const x = (index / Math.max(points.length - 1, 1)) * width;
      const y = height - ((point.value - min) / Math.max(max - min, 0.001)) * height;
      return `${index === 0 ? "M" : "L"} ${x.toFixed(2)} ${y.toFixed(2)}`;
    })
    .join(" ");
}

function renderChart(targetId, keys) {
  if (!state.history) return;
  const parameters = new Map(state.bootstrap.parameters.map((item) => [item.key, item]));
  const width = 640;
  const height = 180;
  const colors = ["#105f4f", "#dc8f00", "#b53a2b", "#3f79c7"];
  const available = keys
    .map((key) => ({ key, points: state.history.series[key] || [], config: parameters.get(key) }))
    .filter((item) => item.points.length);
  const combined = available.flatMap((item) => item.points);
  if (!combined.length) {
    el(targetId).innerHTML = "";
    return;
  }
  const min = Math.min(...combined.map((item) => item.value));
  const max = Math.max(...combined.map((item) => item.value));

  // Метки оси Y (4 линии сетки)
  const gridLines = Array.from({ length: 5 }).map((_, i) => {
    const yVal = min + (i / 4) * (max - min);
    const y = height - (i / 4) * height;
    return `
      <line x1="0" y1="${y}" x2="${width}" y2="${y}" stroke="rgba(120,120,120,0.15)"></line>
      <text x="2" y="${y - 3}" fill="var(--muted)" font-size="10">${yVal.toFixed(1)}</text>`;
  }).join("");

  const markers = (state.history.markers || [])
    .map((marker) => {
      const ratio = (marker.ts - state.history.from) / Math.max(state.history.to - state.history.from, 1);
      const x = ratio * width;
      return `<line x1="${x}" y1="0" x2="${x}" y2="${height}" stroke="rgba(181,58,43,0.35)" stroke-dasharray="4 5"></line>`;
    })
    .join("");
  const paths = available
    .map((item, index) => {
      const d = pathFromSeries(item.points, min, max, colors[index % colors.length], width, height);
      return `<path d="${d}" fill="none" stroke="${colors[index % colors.length]}" stroke-width="2.5" stroke-linejoin="round"></path>`;
    })
    .join("");
  const legend = available
    .map(
      (item, index) =>
        `<circle cx="${10 + index * 155}" cy="${height + 18}" r="5" fill="${colors[index % colors.length]}"></circle>` +
        `<text x="${18 + index * 155}" y="${height + 22}" fill="var(--muted)" font-size="11">${item.config.label}</text>`
    )
    .join("");
  el(targetId).innerHTML = `
    <rect x="0" y="0" width="${width}" height="${height}" rx="8" fill="transparent"></rect>
    ${gridLines}
    ${markers}
    ${paths}
    ${legend}
    <rect class="chart-overlay" x="0" y="0" width="${width}" height="${height}" fill="transparent" style="cursor:crosshair"></rect>
  `;
}

function setupChartTooltips() {
  [
    { svgId: "chart-main", keys: chartGroups.main },
    { svgId: "chart-secondary", keys: chartGroups.secondary },
  ].forEach(({ svgId, keys }) => {
    const svg = el(svgId);
    const tooltip = el("chart-tooltip");

    svg.addEventListener("mousemove", (event) => {
      if (!state.history || !state.bootstrap) return;
      const parameters = new Map(state.bootstrap.parameters.map((p) => [p.key, p]));
      const bbox = svg.getBoundingClientRect();
      const xRatio = Math.max(0, Math.min(1, (event.clientX - bbox.left) / bbox.width));
      const ts = state.history.from + xRatio * (state.history.to - state.history.from);

      const available = keys
        .map((k) => ({ key: k, points: state.history.series[k] || [], config: parameters.get(k) }))
        .filter((s) => s.points.length);

      let html = `<div class="tt-time">${new Date(ts).toLocaleTimeString()}</div>`;
      available.forEach((series) => {
        const idx = Math.round(xRatio * (series.points.length - 1));
        const point = series.points[Math.max(0, Math.min(idx, series.points.length - 1))];
        if (point && series.config) {
          html += `<div class="tt-row"><span>${series.config.label}</span><strong>${point.value} ${series.config.unit}</strong></div>`;
        }
      });

      tooltip.innerHTML = html;
      tooltip.style.display = "block";
      // Не выходить за правый край экрана
      const left = event.clientX + 16 + 200 > window.innerWidth ? event.clientX - 216 : event.clientX + 16;
      tooltip.style.left = left + "px";
      tooltip.style.top = (event.clientY - 10) + "px";

      // Вертикальный крестик
      let crosshair = svg.querySelector(".chart-crosshair");
      if (!crosshair) {
        crosshair = document.createElementNS("http://www.w3.org/2000/svg", "line");
        crosshair.setAttribute("class", "chart-crosshair");
        crosshair.setAttribute("y1", "0");
        crosshair.setAttribute("y2", "180");
        crosshair.setAttribute("stroke", "rgba(120,120,120,0.5)");
        crosshair.setAttribute("stroke-dasharray", "3 3");
        crosshair.setAttribute("pointer-events", "none");
        svg.appendChild(crosshair);
      }
      const svgX = (xRatio * 640).toFixed(1);
      crosshair.setAttribute("x1", svgX);
      crosshair.setAttribute("x2", svgX);
    });

    svg.addEventListener("mouseleave", () => {
      tooltip.style.display = "none";
      const crosshair = svg.querySelector(".chart-crosshair");
      if (crosshair) crosshair.remove();
    });
  });
}

function renderConfig() {
  const editor = el("config-editor");
  const dis = state.role !== "admin" ? "disabled" : "";
  const header = `
    <div class="config-header">
      <div class="config-col-label">Параметр</div>
      <div class="config-col-head" title="Вес в формуле HI">Вес</div>
      <div class="config-col-head" title="Нормальный диапазон — минимум">Норм.min</div>
      <div class="config-col-head" title="Нормальный диапазон — максимум">Норм.max</div>
      <div class="config-col-head" title="Предупреждение — минимум">Warn.min</div>
      <div class="config-col-head" title="Предупреждение — максимум">Warn.max</div>
      <div class="config-col-head" title="Критично — минимум">Crit.min</div>
      <div class="config-col-head" title="Критично — максимум">Crit.max</div>
    </div>`;
  const rows = state.bootstrap.parameters
    .map(
      (p) => `
        <div class="config-item">
          <div class="config-col-label">
            <strong>${p.label}</strong>
            <div class="muted" style="font-size:11px">${p.unit}</div>
          </div>
          <input data-key="${p.key}" data-field="weight"    value="${p.weight}"    ${dis}>
          <input data-key="${p.key}" data-field="normalMin" value="${p.normalMin}" ${dis}>
          <input data-key="${p.key}" data-field="normalMax" value="${p.normalMax}" ${dis}>
          <input data-key="${p.key}" data-field="warnMin"   value="${p.warnMin}"   ${dis}>
          <input data-key="${p.key}" data-field="warnMax"   value="${p.warnMax}"   ${dis}>
          <input data-key="${p.key}" data-field="critMin"   value="${p.critMin}"   ${dis}>
          <input data-key="${p.key}" data-field="critMax"   value="${p.critMax}"   ${dis}>
        </div>`
    )
    .join("");
  editor.innerHTML = header + rows;
  el("config-role").textContent = state.role === "admin" ? "режим администратора" : "режим просмотра";
  el("save-thresholds").classList.toggle("hidden", state.role !== "admin");
}

function renderDashboard(payload) {
  state.current = payload;
  renderHero(payload);
  renderAlerts(payload);
  renderMetrics(payload);
  renderRoute(payload);
}

// Дебаунс — не дёргать /api/history чаще раза в 900 мс (актуально для burst x10)
let _historyDebounce = null;
function debouncedLoadHistory() {
  clearTimeout(_historyDebounce);
  _historyDebounce = setTimeout(loadHistory, 900);
}

async function loadHistory() {
  const params = new URLSearchParams({ minutes: String(state.replayWindow) });
  if (state.replay && state.replayTo) params.set("to", String(state.replayTo));
  const response = await api(`/api/history?${params.toString()}`);
  state.history = response;
  renderChart("chart-main", chartGroups.main);
  renderChart("chart-secondary", chartGroups.secondary);
  el("marker-summary").textContent = `${response.markers.length} отметок`;
  // Полноценный replay: обновляем всё состояние дашборда из исторического снимка
  if (state.replay && response.snapshot) {
    renderDashboard(response.snapshot);
  }
}

async function connectSocket() {
  if (state.socket) state.socket.close();
  const protocol = window.location.protocol === "https:" ? "wss" : "ws";
  const url = `${protocol}://${window.location.host}/ws/telemetry?token=${encodeURIComponent(state.token)}`;
  const socket = new WebSocket(url);
  state.socket = socket;
  setConnection("Подключение");

  socket.onopen = () => {
    _reconnectDelay = 1000; // сброс задержки после успешного подключения
    setConnection("Подключено", true);
    socket.send("ready");
  };

  socket.onmessage = async (event) => {
    const message = JSON.parse(event.data);
    if (message.type !== "telemetry") return;
    state.lastDataTs = Date.now();
    state.livePayload = message.payload; // всегда обновляем live-снимок
    setConnection("Подключено", true);
    if (!state.replay) renderDashboard(message.payload);
    debouncedLoadHistory();
    socket.send("ack");
  };

  socket.onclose = () => {
    if (!state.token) return;  // logout или авто-401 — не переподключаться
    setConnection(`Нет связи (retry ${Math.round(_reconnectDelay / 1000)}с)`);
    clearTimeout(state.reconnectTimer);
    state.reconnectTimer = setTimeout(() => {
      if (!state.token) return;  // повторная проверка перед реконнектом
      _reconnectDelay = Math.min(_reconnectDelay * 2, _RECONNECT_MAX);
      connectSocket();
    }, _reconnectDelay);
  };
}

async function bootstrapDashboard() {
  state.bootstrap = await api(authUrl("/api/bootstrap"));
  renderLoginHints(state.bootstrap.userHints);
  el("locomotive-name").textContent = state.bootstrap.locomotive.id;
  el("locomotive-meta").textContent = `${state.bootstrap.locomotive.route} | ${state.name} (${roleLabel(state.role)})`;
  // PDF engine fallback badge
  const pdfEngine = state.bootstrap.features?.pdf_engine;
  const pdfBadge = el("pdf-mode-badge");
  if (pdfBadge && pdfEngine === "html_fallback") pdfBadge.classList.remove("hidden");
  // Кнопки только для admin
  const adminEls = document.querySelectorAll(".admin-only");
  adminEls.forEach((el_) => el_.classList.toggle("hidden", state.role !== "admin"));
  renderDashboard(state.bootstrap.current);
  renderConfig();
  await loadHistory();
  setupChartTooltips();
  startStaleWatcher();
  connectSocket();
}

async function login(event) {
  event.preventDefault();
  el("login-error").textContent = "";
  try {
    const response = await api("/api/login", {
      method: "POST",
      body: JSON.stringify({
        username: el("username").value,
        password: el("password").value,
      }),
    });
    state.token = response.token;
    state.role = response.role;
    state.name = response.name;
    el("login-view").classList.add("hidden");
    el("dashboard-view").classList.remove("hidden");
    await bootstrapDashboard();
  } catch (error) {
    el("login-error").textContent = "Не удалось войти. Используйте одну из демо-учетных записей ниже.";
  }
}

async function toggleLoad() {
  try {
    const body = { burst_x10: !(state.current?.burstMode) };
    const response = await api(authUrl("/api/load-mode"), { method: "POST", body: JSON.stringify(body) });
    if (state.current) state.current.burstMode = response.burst_x10;
    renderRoute(state.current);
  } catch {
    alert("Режим x10 доступен только администратору.");
  }
}

async function addMarker() {
  const label = window.prompt("Название отметки", "Событие машиниста");
  if (!label) return;
  const note = window.prompt("Короткий комментарий", "Замечена аномалия тяги") || "";
  const ts = state.replay && state.replayTo ? state.replayTo : Date.now();
  await api(authUrl("/api/event-markers"), {
    method: "POST",
    body: JSON.stringify({ label, note, ts }),
  });
  await loadHistory();
}

async function saveThresholds() {
  const inputs = [...document.querySelectorAll("#config-editor input")];
  const grouped = new Map();
  inputs.forEach((input) => {
    const key = input.dataset.key;
    const field = input.dataset.field;
    if (!grouped.has(key)) {
      const source = state.bootstrap.parameters.find((item) => item.key === key);
      grouped.set(key, {
        key,
        weight: source.weight,
        normal_min: source.normalMin,
        normal_max: source.normalMax,
        warn_min: source.warnMin,
        warn_max: source.warnMax,
        crit_min: source.critMin,
        crit_max: source.critMax,
      });
    }
    const item = grouped.get(key);
    if (field === "weight")    item.weight    = Number(input.value);
    if (field === "normalMin") item.normal_min = Number(input.value);
    if (field === "normalMax") item.normal_max = Number(input.value);
    if (field === "warnMin")   item.warn_min   = Number(input.value);
    if (field === "warnMax")   item.warn_max   = Number(input.value);
    if (field === "critMin")   item.crit_min   = Number(input.value);
    if (field === "critMax")   item.crit_max   = Number(input.value);
  });
  await api(authUrl("/api/config/thresholds"), {
    method: "PUT",
    body: JSON.stringify({ items: [...grouped.values()] }),
  });
  alert("Пороги обновлены.");
}

function toggleReplay() {
  state.replay = !state.replay;
  if (!state.replay) {
    state.replayTo = null;
    el("timeline").value = "100";
    // Восстанавливаем последний live-пакет — не ждём следующего WS-сообщения
    if (state.livePayload) renderDashboard(state.livePayload);
  }
  loadHistory();
}

function updateTimeline() {
  const value = Number(el("timeline").value);
  if (!state.replay) return;
  const now = Date.now();
  const delta = ((100 - value) / 100) * state.replayWindow * 60 * 1000;
  state.replayTo = Math.round(now - delta);
  el("timeline-label").textContent = new Date(state.replayTo).toLocaleTimeString();
  loadHistory();
}

async function downloadExport(format) {
  const minutes = Number(el("export-minutes").value);
  const blob = await api(authUrl("/api/export", { format, minutes }));
  if (!blob) return;
  const contentType = blob.type || "";
  // Если бэкенд вернул HTML (fallback без WeasyPrint) — открываем в новой вкладке
  if (format === "pdf" && contentType.includes("text/html")) {
    const url = URL.createObjectURL(blob);
    window.open(url);
    return;
  }
  const ext = format === "pdf" ? "pdf" : format;
  const link = document.createElement("a");
  link.href = URL.createObjectURL(blob);
  link.download = `report.${ext}`;
  link.click();
}

function toggleTheme() {
  state.dark = !state.dark;
  document.body.classList.toggle("dark", state.dark);
}

function bindEvents() {
  el("login-form").addEventListener("submit", login);
  el("logout-btn").addEventListener("click", () => doLogout(true));
  el("toggle-load").addEventListener("click", toggleLoad);
  el("scenario-btn").addEventListener("click", async () => {
    const active = !state.current?.emergencyMode;
    try {
      await api(authUrl("/api/scenario"), { method: "POST", body: JSON.stringify({ active }) });
    } catch { alert("Аварийный сценарий доступен только администратору."); }
  });
  el("add-marker").addEventListener("click", addMarker);
  el("save-thresholds").addEventListener("click", saveThresholds);
  el("toggle-replay").addEventListener("click", toggleReplay);
  el("timeline").addEventListener("input", updateTimeline);
  el("window-select").addEventListener("change", async (event) => {
    state.replayWindow = Number(event.target.value);
    await loadHistory();
  });
  el("toggle-theme").addEventListener("click", toggleTheme);
  el("formula-toggle").addEventListener("click", () => {
    const panel = el("formula-panel");
    panel.classList.toggle("hidden");
    el("formula-toggle").textContent = panel.classList.contains("hidden") ? "Как считается?" : "Скрыть";
  });
  el("open-export").addEventListener("click", () => el("export-dialog").showModal());
  el("export-csv").addEventListener("click", () => downloadExport("csv"));
  el("export-pdf").addEventListener("click", () => downloadExport("pdf"));

  // Клавиатурный зум графиков: + расширяет окно, - сужает
  document.addEventListener("keydown", (event) => {
    if (!state.token) return; // только на дашборде
    const sel = el("window-select");
    if (!sel) return;
    const opts = [...sel.options];
    const ci = opts.findIndex((o) => o.selected);
    if ((event.key === "+" || event.key === "=") && ci > 0) {
      sel.selectedIndex = ci - 1;
      state.replayWindow = Number(sel.value);
      loadHistory();
    } else if (event.key === "-" && ci < opts.length - 1) {
      sel.selectedIndex = ci + 1;
      state.replayWindow = Number(sel.value);
      loadHistory();
    }
  });
}

async function initHints() {
  try {
    const response = await fetch("/api/health");
    if (response.ok) {
      el("login-hints").innerHTML = `<div class="muted" style="font-size:12px">Используйте учётные данные из технической документации.</div>`;
    }
  } catch {
    // no-op
  }
}

bindEvents();
initHints();
