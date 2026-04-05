import asyncio
import base64
import csv
import io
import json
import logging
import math
import secrets
import sqlite3
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Optional

from fastapi import Depends, FastAPI, Header, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

try:
    from weasyprint import HTML as _WeasyprintHTML
    _WEASYPRINT_AVAILABLE = True
except Exception:
    _WEASYPRINT_AVAILABLE = False


BASE_DIR = Path(__file__).resolve().parent.parent
STATIC_DIR = BASE_DIR / "static"
DATA_DIR = BASE_DIR / "data"
DB_PATH = DATA_DIR / "telemetry.db"
DATA_DIR.mkdir(exist_ok=True)

UTC = timezone.utc
LOCOMOTIVE_ID = "KTZH-2TE10"
RETENTION_HOURS = 72
LIVE_POINTS = 900
UI_BATCH_SECONDS = 1

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("loco.twin")

_start_time = time.time()


def utc_now() -> datetime:
    return datetime.now(tz=UTC)


def dt_to_ms(dt: datetime) -> int:
    return int(dt.timestamp() * 1000)


def ms_to_dt(value: int) -> datetime:
    return datetime.fromtimestamp(value / 1000, tz=UTC)


@dataclass
class ParameterConfig:
    key: str
    label: str
    unit: str
    group: str
    normal_min: float
    normal_max: float
    warn_min: float
    warn_max: float
    crit_min: float
    crit_max: float
    weight: float
    direction: str
    description: str


PARAMETERS: List[ParameterConfig] = [
    ParameterConfig("speed", "Скорость", "км/ч", "motion", 45, 90, 35, 100, 20, 115, 0.6, "WINDOW", "Текущая скорость тяги"),
    ParameterConfig("traction_current", "Тяговый ток", "A", "electric", 180, 330, 150, 360, 110, 400, 1.0, "WINDOW", "Основной тяговый ток"),
    ParameterConfig("battery_voltage", "Напряжение батареи", "V", "electric", 71, 77, 69, 79, 66, 82, 0.8, "WINDOW", "Батарея цепей управления"),
    ParameterConfig("engine_temp", "Температура двигателя", "°C", "thermal", 72, 92, 68, 98, 62, 108, 1.2, "WINDOW", "Температура блока двигателя"),
    ParameterConfig("coolant_temp", "Температура охлаждения", "°C", "thermal", 65, 84, 61, 90, 55, 98, 1.0, "WINDOW", "Температура контура охлаждения"),
    ParameterConfig("oil_pressure", "Давление масла", "бар", "mechanical", 4.8, 6.8, 4.2, 7.3, 3.2, 8.0, 1.3, "WINDOW", "Давление смазки двигателя"),
    ParameterConfig("brake_line_pressure", "Тормозная магистраль", "бар", "braking", 4.8, 5.6, 4.3, 5.9, 3.8, 6.3, 1.1, "WINDOW", "Давление в тормозной магистрали"),
    ParameterConfig("compressor_temp", "Температура компрессора", "°C", "pneumatic", 55, 82, 50, 88, 43, 95, 0.8, "WINDOW", "Температура воздушного компрессора"),
    ParameterConfig("fuel_level", "Уровень топлива", "%", "fuel", 32, 100, 22, 100, 10, 100, 0.5, "LOW_BAD", "Остаток топлива"),
    ParameterConfig("fuel_flow", "Расход топлива", "л/ч", "fuel", 110, 240, 90, 270, 70, 320, 0.7, "WINDOW", "Текущий расход топлива"),
    ParameterConfig("traction_motor_temp", "Температура тягового двигателя", "°C", "electric", 50, 95, 45, 102, 38, 112, 1.2, "WINDOW", "Температура обмотки тягового двигателя"),
    ParameterConfig("wheel_slip", "Буксование", "%", "motion", 0, 4, 0, 7, 0, 11, 1.0, "HIGH_BAD", "Относительный уровень буксования"),
    ParameterConfig("vibration", "Вибрация рамы", "мм/с", "mechanical", 0, 5.5, 0, 7.0, 0, 9.5, 1.1, "HIGH_BAD", "RMS вибрация рамы"),
    ParameterConfig("pantograph_voltage", "Напряжение токоприемника", "кВ", "electric", 23, 27, 21, 29, 18, 31, 0.9, "WINDOW", "Входное высокое напряжение"),
    ParameterConfig("traction_efficiency", "Эффективность тяги", "%", "motion", 78, 100, 70, 100, 58, 100, 0.8, "LOW_BAD", "Текущая эффективность тяги"),
]

PARAMETER_MAP = {item.key: item for item in PARAMETERS}


class EMAFilter:
    """Экспоненциальное скользящее среднее для сглаживания телеметрического сигнала."""

    def __init__(self, alpha: float = 0.25) -> None:
        self.alpha = alpha
        self._state: Dict[str, float] = {}

    def smooth(self, key: str, value: float) -> float:
        if key not in self._state:
            self._state[key] = value
            return value
        s = self.alpha * value + (1.0 - self.alpha) * self._state[key]
        self._state[key] = s
        return round(s, 3)

    def smooth_all(self, values: Dict[str, float]) -> Dict[str, float]:
        return {k: self.smooth(k, v) for k, v in values.items()}

USERS = {
    "admin": {"password": "admin123", "role": "admin", "name": "Инженер управления"},
    "viewer": {"password": "viewer123", "role": "viewer", "name": "Диспетчер демо"},
}

TOKEN_TTL_SECONDS = 8 * 3600  # 8 часов

TOKENS: Dict[str, dict] = {}


class LoginRequest(BaseModel):
    username: str
    password: str


class EventMarkerRequest(BaseModel):
    ts: Optional[int] = None
    label: str
    note: str = ""


class LoadModeRequest(BaseModel):
    burst_x10: bool


class ScenarioRequest(BaseModel):
    active: bool


class ThresholdUpdate(BaseModel):
    key: str
    weight: float
    normal_min: float
    normal_max: float
    warn_min: float
    warn_max: float
    crit_min: float
    crit_max: float


class ThresholdUpdateRequest(BaseModel):
    items: List[ThresholdUpdate]


class Storage:
    def __init__(self, db_path: Path) -> None:
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self._last_ts_ms: Optional[int] = None
        self._last_snap_ts_ms: Optional[int] = None
        self._init_db()

    def _init_db(self) -> None:
        self.conn.executescript(
            """
            create table if not exists telemetry_point (
                id integer primary key autoincrement,
                locomotive_id text not null,
                ts_ms integer not null,
                param_key text not null,
                value real not null,
                quality text not null
            );
            create index if not exists idx_tp_time on telemetry_point (ts_ms);
            create index if not exists idx_tp_param_time on telemetry_point (param_key, ts_ms);
            create unique index if not exists idx_tp_unique on telemetry_point (locomotive_id, ts_ms, param_key);

            create table if not exists health_snapshot (
                id integer primary key autoincrement,
                locomotive_id text not null,
                ts_ms integer not null,
                health_index integer not null,
                state text not null,
                payload text not null
            );
            create index if not exists idx_hs_time on health_snapshot (ts_ms);
            create unique index if not exists idx_hs_unique on health_snapshot (locomotive_id, ts_ms);

            create table if not exists event_marker (
                id integer primary key autoincrement,
                locomotive_id text not null,
                ts_ms integer not null,
                label text not null,
                note text not null
            );

            create table if not exists config_threshold (
                param_key text primary key,
                weight real not null,
                normal_min real not null,
                normal_max real not null,
                warn_min real not null,
                warn_max real not null,
                crit_min real not null,
                crit_max real not null
            );
            """
        )
        self.conn.commit()

    def load_thresholds(self) -> List[dict]:
        rows = self.conn.execute("select * from config_threshold").fetchall()
        return [dict(row) for row in rows]

    def save_threshold(self, key: str, weight: float, normal_min: float, normal_max: float,
                       warn_min: float, warn_max: float, crit_min: float, crit_max: float) -> None:
        self.conn.execute(
            """
            insert into config_threshold
                (param_key, weight, normal_min, normal_max, warn_min, warn_max, crit_min, crit_max)
            values (?, ?, ?, ?, ?, ?, ?, ?)
            on conflict(param_key) do update set
                weight = excluded.weight,
                normal_min = excluded.normal_min,
                normal_max = excluded.normal_max,
                warn_min = excluded.warn_min,
                warn_max = excluded.warn_max,
                crit_min = excluded.crit_min,
                crit_max = excluded.crit_max
            """,
            (key, weight, normal_min, normal_max, warn_min, warn_max, crit_min, crit_max),
        )
        self.conn.commit()

    def insert_points(self, ts_ms: int, values: Dict[str, float]) -> bool:
        """Вставляет точки телеметрии. Пропускает дубликат по ts_ms. Возвращает True если вставлено."""
        if ts_ms == self._last_ts_ms:
            logger.debug("Duplicate ts_ms=%d — skipping telemetry insert", ts_ms)
            return False
        rows = [(LOCOMOTIVE_ID, ts_ms, key, value, "OK") for key, value in values.items()]
        self.conn.executemany(
            "insert or ignore into telemetry_point (locomotive_id, ts_ms, param_key, value, quality) values (?, ?, ?, ?, ?)",
            rows,
        )
        self.conn.commit()
        self._last_ts_ms = ts_ms
        return True

    def insert_snapshot(self, ts_ms: int, health_index: int, state: str, payload: dict) -> bool:
        """Вставляет снимок состояния. Пропускает дубликат по ts_ms. Возвращает True если вставлено."""
        if ts_ms == self._last_snap_ts_ms:
            logger.debug("Duplicate snap ts_ms=%d — skipping snapshot insert", ts_ms)
            return False
        self.conn.execute(
            "insert or ignore into health_snapshot (locomotive_id, ts_ms, health_index, state, payload) values (?, ?, ?, ?, ?)",
            (LOCOMOTIVE_ID, ts_ms, health_index, state, json.dumps(payload)),
        )
        self.conn.commit()
        self._last_snap_ts_ms = ts_ms
        return True

    def prune(self) -> None:
        cutoff = int((utc_now() - timedelta(hours=RETENTION_HOURS)).timestamp() * 1000)
        self.conn.execute("delete from telemetry_point where ts_ms < ?", (cutoff,))
        self.conn.execute("delete from health_snapshot where ts_ms < ?", (cutoff,))
        self.conn.execute("delete from event_marker where ts_ms < ?", (cutoff,))
        self.conn.commit()

    def history(self, from_ms: int, to_ms: int, params: Optional[List[str]] = None) -> Dict[str, list]:
        if params:
            placeholders = ",".join("?" for _ in params)
            rows = self.conn.execute(
                f"""
                select ts_ms, param_key, value
                from telemetry_point
                where ts_ms between ? and ? and param_key in ({placeholders})
                order by ts_ms asc
                """,
                [from_ms, to_ms, *params],
            ).fetchall()
        else:
            rows = self.conn.execute(
                """
                select ts_ms, param_key, value
                from telemetry_point
                where ts_ms between ? and ?
                order by ts_ms asc
                """,
                (from_ms, to_ms),
            ).fetchall()
        result: Dict[str, list] = {}
        for row in rows:
            result.setdefault(row["param_key"], []).append({"ts": row["ts_ms"], "value": round(row["value"], 3)})
        return result

    def last_snapshot(self) -> Optional[dict]:
        row = self.conn.execute(
            "select payload from health_snapshot order by ts_ms desc limit 1"
        ).fetchone()
        return json.loads(row["payload"]) if row else None

    def markers(self, from_ms: int, to_ms: int) -> List[dict]:
        rows = self.conn.execute(
            """
            select id, ts_ms, label, note
            from event_marker
            where ts_ms between ? and ?
            order by ts_ms asc
            """,
            (from_ms, to_ms),
        ).fetchall()
        return [{"id": row["id"], "ts": row["ts_ms"], "label": row["label"], "note": row["note"]} for row in rows]

    def snapshot_at(self, to_ms: int) -> Optional[dict]:
        """Ближайший снимок состояния не позже to_ms — используется для replay."""
        row = self.conn.execute(
            "select payload from health_snapshot where ts_ms <= ? order by ts_ms desc limit 1",
            (to_ms,),
        ).fetchone()
        return json.loads(row["payload"]) if row else None

    def add_marker(self, marker: EventMarkerRequest) -> dict:
        ts_ms = marker.ts or dt_to_ms(utc_now())
        cursor = self.conn.execute(
            "insert into event_marker (locomotive_id, ts_ms, label, note) values (?, ?, ?, ?)",
            (LOCOMOTIVE_ID, ts_ms, marker.label.strip(), marker.note.strip()),
        )
        self.conn.commit()
        return {"id": cursor.lastrowid, "ts": ts_ms, "label": marker.label.strip(), "note": marker.note.strip()}

    def export_rows(self, from_ms: int, to_ms: int) -> List[sqlite3.Row]:
        return self.conn.execute(
            """
            select ts_ms, param_key, value, quality
            from telemetry_point
            where ts_ms between ? and ?
            order by ts_ms asc, param_key asc
            """,
            (from_ms, to_ms),
        ).fetchall()


class RealtimeHub:
    def __init__(self) -> None:
        self.connections: List[WebSocket] = []

    async def connect(self, websocket: WebSocket) -> None:
        await websocket.accept()
        self.connections.append(websocket)
        logger.info("WebSocket client connected (total: %d)", len(self.connections))

    def disconnect(self, websocket: WebSocket) -> None:
        if websocket in self.connections:
            self.connections.remove(websocket)
            logger.info("WebSocket client disconnected (total: %d)", len(self.connections))

    async def broadcast(self, payload: dict) -> None:
        stale = []
        for connection in self.connections:
            try:
                await connection.send_json(payload)
            except Exception:
                stale.append(connection)
        for connection in stale:
            self.disconnect(connection)


def clamp(value: float, lower: float, upper: float) -> float:
    return max(lower, min(upper, value))


def score_parameter(config: ParameterConfig, value: float) -> float:
    if config.direction == "LOW_BAD":
        if value >= config.normal_min:
            return 1.0
        return clamp((value - config.crit_min) / max(0.001, config.normal_min - config.crit_min), 0.0, 1.0)

    if config.direction == "HIGH_BAD":
        if value <= config.normal_max:
            return 1.0
        return clamp((config.crit_max - value) / max(0.001, config.crit_max - config.normal_max), 0.0, 1.0)

    if config.direction == "WINDOW":
        if config.normal_min <= value <= config.normal_max:
            return 1.0
        if value < config.normal_min:
            return clamp((value - config.crit_min) / max(0.001, config.normal_min - config.crit_min), 0.0, 1.0)
        return clamp((config.crit_max - value) / max(0.001, config.crit_max - config.normal_max), 0.0, 1.0)

    return 1.0


def state_from_score(score: float) -> str:
    if score >= 75:
        return "НОРМА"
    if score >= 45:
        return "ВНИМАНИЕ"
    return "КРИТИЧНО"


def validate_telemetry(values: Dict[str, float]) -> Dict[str, float]:
    """Проверяет и очищает сырые телеметрические значения: пропуски, NaN/Inf, выбросы."""
    clean: Dict[str, float] = {}
    for key, value in values.items():
        if not isinstance(value, (int, float)) or math.isnan(value) or math.isinf(value):
            logger.warning("Dropping invalid telemetry value %s=%r", key, value)
            continue
        cfg = PARAMETER_MAP.get(key)
        if cfg:
            lo = min(cfg.crit_min, 0.0)
            hi = cfg.crit_max * 2.5
            if value < lo or value > hi:
                clamped = clamp(value, cfg.crit_min, cfg.crit_max)
                logger.warning("Outlier %s=%.3f clipped to %.3f", key, value, clamped)
                value = clamped
        clean[key] = value
    return clean


def make_html_report(summary: dict, markers: List[dict]) -> str:
    """Генерирует HTML-отчёт с корректной поддержкой кириллицы и автопечатью."""
    health_color = "#105f4f" if summary["health_avg"] >= 75 else "#dc8f00" if summary["health_avg"] >= 45 else "#b53a2b"

    def rows(items: list, cols: list) -> str:
        return "".join(
            "<tr>" + "".join(f"<td>{r[c]}</td>" for c in cols) + "</tr>"
            for r in items
        ) or f"<tr><td colspan='{len(cols)}'>—</td></tr>"

    factor_rows = "".join(
        f"<tr><td>{f['label']}</td><td>{f['value']} {f['unit']}</td>"
        f"<td>{f['impact']:.1f}</td><td>{f['score']*100:.0f}/100</td></tr>"
        for f in summary["top_factors"]
    ) or "<tr><td colspan='4'>—</td></tr>"

    alert_rows = "".join(
        f"<tr><td class='sev-{a['severity'].lower()}'>[{a['severity']}]</td>"
        f"<td>{a['message']}</td><td>{a['value']} {a['unit']}</td></tr>"
        for a in summary["alerts"]
    ) or "<tr><td colspan='3'>Нет активных алертов</td></tr>"

    marker_rows = "".join(
        f"<tr><td>{ms_to_dt(m['ts']).strftime('%H:%M:%S')}</td>"
        f"<td>{m['label']}</td><td>{m['note']}</td></tr>"
        for m in markers
    ) or "<tr><td colspan='3'>Нет отметок</td></tr>"

    return f"""<!doctype html>
<html lang="ru">
<head>
<meta charset="UTF-8">
<title>Отчёт — {LOCOMOTIVE_ID}</title>
<style>
  body {{font-family:"Segoe UI",Arial,sans-serif;color:#1d2422;padding:40px;max-width:820px;margin:0 auto;font-size:14px}}
  h1 {{color:#105f4f;margin-bottom:4px}} .meta {{color:#5e6b68;margin:0 0 24px}}
  h2 {{font-size:12px;text-transform:uppercase;letter-spacing:.1em;color:#5e6b68;margin:28px 0 8px;border-bottom:1px solid #e0ddd6;padding-bottom:4px}}
  .badge {{display:inline-block;padding:6px 20px;border-radius:999px;color:#fff;background:{health_color};font-size:26px;font-weight:700}}
  .range {{margin-left:12px;color:#5e6b68;font-size:13px}}
  table {{width:100%;border-collapse:collapse;margin-top:4px}}
  th,td {{text-align:left;padding:7px 10px;border-bottom:1px solid #e9e5dc}}
  th {{background:#f5f1e8;font-weight:600}}
  .sev-crit {{color:#b53a2b;font-weight:700}} .sev-warn {{color:#dc8f00;font-weight:700}}
  .print-btn {{margin-top:28px;padding:10px 24px;background:#105f4f;color:#fff;border:none;border-radius:999px;cursor:pointer;font-size:14px}}
  @media print {{.print-btn{{display:none}}body{{padding:20px}}}}
</style>
</head>
<body>
<h1>Цифровой двойник локомотива</h1>
<p class="meta"><strong>{LOCOMOTIVE_ID}</strong> &nbsp;·&nbsp; {summary["window_from"]} — {summary["window_to"]}</p>

<h2>Индекс здоровья</h2>
<span class="badge">{summary["health_avg"]}</span>
<span class="range">мин: {summary["health_min"]} &nbsp;·&nbsp; макс: {summary["health_max"]}</span>

<h2>Топ-5 факторов деградации</h2>
<table>
  <tr><th>Параметр</th><th>Значение</th><th>Вклад impact</th><th>Score</th></tr>
  {factor_rows}
</table>

<h2>Активные алерты</h2>
<table>
  <tr><th>Уровень</th><th>Сообщение</th><th>Значение</th></tr>
  {alert_rows}
</table>

<h2>Отметки событий</h2>
<table>
  <tr><th>Время</th><th>Метка</th><th>Комментарий</th></tr>
  {marker_rows}
</table>

<button class="print-btn" onclick="window.print()">Распечатать / Сохранить PDF</button>
<script>setTimeout(()=>window.print(),400);</script>
</body>
</html>"""


class Simulator:
    def __init__(self, storage: Storage, hub: RealtimeHub) -> None:
        self.storage = storage
        self.hub = hub
        self.history_window: deque = deque(maxlen=LIVE_POINTS)
        self.current_payload: Optional[dict] = None
        self.burst_x10 = False
        self.force_emergency = False
        self.phase = 0.0
        self.open_alerts: Dict[str, dict] = {}
        self.ema = EMAFilter(alpha=0.25)

    def build_values(self, tick: float) -> Dict[str, float]:
        drift = 1 + 0.25 * math.sin(tick / 40)
        stress = 1 if int(tick) % 180 < 140 else 1.22
        values = {
            "speed": 68 + 13 * math.sin(tick / 11),
            "traction_current": 250 + 52 * math.sin(tick / 9) * drift,
            "battery_voltage": 74 + 1.6 * math.sin(tick / 23),
            "engine_temp": 84 + 7 * math.sin(tick / 17) * stress,
            "coolant_temp": 76 + 6 * math.sin(tick / 20 + 0.8) * stress,
            "oil_pressure": 5.8 + 0.7 * math.sin(tick / 15),
            "brake_line_pressure": 5.2 + 0.35 * math.sin(tick / 12 + 1.2),
            "compressor_temp": 70 + 9 * math.sin(tick / 14 + 0.4) * stress,
            "fuel_level": 88 - (tick / 180),
            "fuel_flow": 180 + 35 * math.sin(tick / 8),
            "traction_motor_temp": 82 + 11 * math.sin(tick / 18 + 0.2) * stress,
            "wheel_slip": abs(1.5 + 2 * math.sin(tick / 13)),
            "vibration": abs(3.2 + 2.4 * math.sin(tick / 10 + 0.7)) * stress,
            "pantograph_voltage": 25 + 1.8 * math.sin(tick / 26),
            "traction_efficiency": 86 + 6 * math.sin(tick / 16) - (3 if stress > 1.1 else 0),
        }
        if int(tick) % 120 > 105:
            values["oil_pressure"] -= 1.4
            values["engine_temp"] += 8
            values["vibration"] += 2.1
        if self.force_emergency:
            values["oil_pressure"] = max(0.0, values["oil_pressure"] - 2.5)
            values["engine_temp"] = values["engine_temp"] + 18
            values["vibration"] = values["vibration"] + 4.0
            values["wheel_slip"] = min(values.get("wheel_slip", 0) + 5.0, 15.0)
            values["coolant_temp"] = values["coolant_temp"] + 12
        return {key: round(value, 3) for key, value in values.items()}

    def evaluate(self, ts_ms: int, values: Dict[str, float]) -> dict:
        factors = []
        alerts = []
        weighted_total = 0.0
        total_weight = 0.0

        for key, value in values.items():
            config = PARAMETER_MAP[key]
            score = score_parameter(config, value)
            impact = round(config.weight * (1 - score) * 100, 2)
            factors.append(
                {
                    "key": key,
                    "label": config.label,
                    "value": round(value, 2),
                    "unit": config.unit,
                    "impact": impact,
                    "score": round(score, 3),
                }
            )
            weighted_total += config.weight * score
            total_weight += config.weight

            severity = None
            if score < 0.25:
                severity = "CRIT"
            elif score < 0.55:
                severity = "WARN"
            if severity:
                alert = {
                    "code": key.upper(),
                    "severity": severity,
                    "message": f"{config.label} вышел за безопасный диапазон",
                    "recommendation": f"Проверьте параметр «{config.label.lower()}» и снизьте тяговую нагрузку, если отклонение сохраняется.",
                    "value": round(value, 2),
                    "unit": config.unit,
                    "ts": ts_ms,
                }
                alerts.append(alert)
                self.open_alerts[key] = alert
            elif key in self.open_alerts:
                self.open_alerts.pop(key, None)

        health = round(100 * weighted_total / max(total_weight, 0.001))
        penalties = sum(20 if item["severity"] == "CRIT" else 5 for item in alerts)
        health = max(0, health - penalties)
        top_factors = sorted(factors, key=lambda item: item["impact"], reverse=True)[:5]
        state = state_from_score(health)
        # Top-3 рекомендации: сначала CRIT, потом WARN (для «Действия» панели в UI)
        sorted_alerts = sorted(
            self.open_alerts.values(),
            key=lambda a: (0 if a["severity"] == "CRIT" else 1, a["ts"]),
        )
        top_actions = [a["recommendation"] for a in sorted_alerts[:3]]

        payload = {
            "ts": ts_ms,
            "locomotive": {
                "id": LOCOMOTIVE_ID,
                "route": "Актогай - Алматы",
                "segment": "Участок 14 / Северный коридор",
                "positionKm": round(114.2 + (values["speed"] / 200), 2),
            },
            "healthIndex": health,
            "healthState": state,
            "topFactors": top_factors,
            "values": values,
            "alerts": sorted(self.open_alerts.values(), key=lambda item: (item["severity"], item["ts"]), reverse=True)[:8],
            "topActions": top_actions,
            "burstMode": self.burst_x10,
            "emergencyMode": self.force_emergency,
        }
        return payload

    async def run(self) -> None:
        # Интервал между пакетами в burst-режиме: 10 пакетов × 80 мс ≈ 0.8 с,
        # затем короткий сон 0.15 с, итого цикл ~1 с при буксте или ровно 1 с без него.
        _BURST_STEP_S = 0.08
        while True:
            self.phase += 1
            iterations = 10 if self.burst_x10 else 1
            last_payload = None
            for index in range(iterations):
                tick = self.phase + index / 10
                ts_ms = dt_to_ms(utc_now())
                raw_values = self.build_values(tick)
                # Валидация: фильтруем выбросы и некорректные значения
                validated = validate_telemetry(raw_values)
                # Сглаживание EMA: убираем высокочастотный шум перед оценкой
                values = self.ema.smooth_all(validated)
                last_payload = self.evaluate(ts_ms, values)
                self.storage.insert_points(ts_ms, values)
                self.storage.insert_snapshot(ts_ms, last_payload["healthIndex"], last_payload["healthState"], last_payload)
                self.history_window.append(last_payload)
                if self.burst_x10:
                    # Каждый промежуточный пакет идёт в WS — клиент видит реальный поток данных
                    self.current_payload = last_payload
                    await self.hub.broadcast({"type": "telemetry", "payload": last_payload})
                    logger.debug("Burst tick %d/10: health=%d state=%s", index + 1,
                                 last_payload["healthIndex"], last_payload["healthState"])
                    await asyncio.sleep(_BURST_STEP_S)
            self.storage.prune()
            if last_payload:
                self.current_payload = last_payload
                if not self.burst_x10:
                    # Обычный режим: один пакет в секунду
                    await self.hub.broadcast({"type": "telemetry", "payload": last_payload})
            # В burst-режиме уже потрачено ~0.8 с на рассылку; дополняем до ~1 с
            sleep_s = max(0.05, UI_BATCH_SECONDS - iterations * _BURST_STEP_S)
            await asyncio.sleep(sleep_s)

    def bootstrap(self) -> dict:
        payload = self.current_payload or self.storage.last_snapshot() or self.evaluate(dt_to_ms(utc_now()), self.build_values(0))
        return {
            "userHints": [{"username": user, "password": USERS[user]["password"], "role": USERS[user]["role"]} for user in USERS],
            "locomotive": payload["locomotive"],
            "current": payload,
            "parameters": [
                {
                    "key": item.key,
                    "label": item.label,
                    "unit": item.unit,
                    "group": item.group,
                    "weight": item.weight,
                    "normalMin": item.normal_min,
                    "normalMax": item.normal_max,
                    "warnMin": item.warn_min,
                    "warnMax": item.warn_max,
                    "critMin": item.crit_min,
                    "critMax": item.crit_max,
                    "description": item.description,
                }
                for item in PARAMETERS
            ],
            "loadMode": {"burst_x10": self.burst_x10},
            "features": {
                "pdf_engine": "weasyprint" if _WEASYPRINT_AVAILABLE else "html_fallback",
            },
        }


storage = Storage(DB_PATH)
hub = RealtimeHub()
simulator = Simulator(storage, hub)
app = FastAPI(title="Locomotive Digital Twin MVP", version="0.1.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


async def get_token_param(
    authorization: Optional[str] = Header(None),
    token: Optional[str] = Query(None),
) -> str:
    """Читает токен из заголовка Authorization: Bearer ... или из query-параметра token= (WS fallback)."""
    if authorization and authorization.startswith("Bearer "):
        extracted = authorization[7:].strip()
        if extracted:
            return extracted
    if token:
        return token
    raise HTTPException(status_code=401, detail="Unauthorized")


async def get_token_optional(
    authorization: Optional[str] = Header(None),
    token: Optional[str] = Query(None),
) -> Optional[str]:
    """Как get_token_param, но не бросает исключение — нужен для logout."""
    if authorization and authorization.startswith("Bearer "):
        extracted = authorization[7:].strip()
        if extracted:
            return extracted
    return token


def auth_from_token(token: str) -> dict:
    if not token or token not in TOKENS:
        raise HTTPException(status_code=401, detail="Unauthorized")
    entry = TOKENS[token]
    if time.time() > entry["expires_at"]:
        TOKENS.pop(token, None)
        raise HTTPException(status_code=401, detail="Token expired")
    return entry


@app.on_event("startup")
async def startup_event() -> None:
    saved = storage.load_thresholds()
    for row in saved:
        cfg = PARAMETER_MAP.get(row["param_key"])
        if cfg:
            cfg.weight = row["weight"]
            cfg.normal_min = row["normal_min"]
            cfg.normal_max = row["normal_max"]
            cfg.warn_min = row["warn_min"]
            cfg.warn_max = row["warn_max"]
            cfg.crit_min = row["crit_min"]
            cfg.crit_max = row["crit_max"]
    if saved:
        logger.info("Loaded %d persisted threshold(s) from DB", len(saved))
    asyncio.create_task(simulator.run())
    logger.info("Locomotive Digital Twin started — simulator running at %d Hz (burst=x10 disabled)", 1)


@app.get("/")
async def root() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/health")
async def health() -> dict:
    return {"status": "ok", "time": utc_now().isoformat(), "connections": len(hub.connections)}


@app.post("/api/login")
async def login(body: LoginRequest) -> dict:
    user = USERS.get(body.username)
    if not user or user["password"] != body.password:
        raise HTTPException(status_code=401, detail="Invalid credentials")
    token = secrets.token_urlsafe(24)
    TOKENS[token] = {
        "username": body.username,
        "role": user["role"],
        "name": user["name"],
        "expires_at": time.time() + TOKEN_TTL_SECONDS,
    }
    return {"token": token, "role": user["role"], "name": user["name"], "expires_in": TOKEN_TTL_SECONDS}


@app.post("/api/logout")
async def logout(token: Optional[str] = Depends(get_token_optional)) -> dict:
    if token:
        TOKENS.pop(token, None)
    return {"status": "ok"}


@app.get("/api/bootstrap")
async def bootstrap(token: str = Depends(get_token_param)) -> dict:
    auth_from_token(token)
    return simulator.bootstrap()


@app.get("/api/history")
async def history(
    token: str = Depends(get_token_param),
    minutes: int = Query(15, ge=1, le=180),
    params: Optional[str] = None,
    to: Optional[int] = None,
) -> dict:
    auth_from_token(token)
    to_ms = to or dt_to_ms(utc_now())
    from_ms = to_ms - minutes * 60 * 1000
    keys = [item.strip() for item in params.split(",")] if params else None
    # snapshot включается только при replay (явный параметр to), чтобы фронт
    # мог восстановить полное состояние дашборда на нужный момент времени
    snapshot = storage.snapshot_at(to_ms) if to else None
    return {
        "from": from_ms,
        "to": to_ms,
        "series": storage.history(from_ms, to_ms, keys),
        "markers": storage.markers(from_ms, to_ms),
        "snapshot": snapshot,
    }


@app.get("/api/config/thresholds")
async def get_thresholds(token: str = Depends(get_token_param)) -> dict:
    auth_from_token(token)
    return {
        "items": [
            {
                "key": item.key,
                "label": item.label,
                "weight": item.weight,
                "normal_min": item.normal_min,
                "normal_max": item.normal_max,
                "warn_min": item.warn_min,
                "warn_max": item.warn_max,
                "crit_min": item.crit_min,
                "crit_max": item.crit_max,
            }
            for item in PARAMETERS
        ]
    }


@app.put("/api/config/thresholds")
async def update_thresholds(body: ThresholdUpdateRequest, token: str = Depends(get_token_param)) -> dict:
    auth = auth_from_token(token)
    if auth["role"] != "admin":
        raise HTTPException(status_code=403, detail="Admin access required")
    for update in body.items:
        current = PARAMETER_MAP.get(update.key)
        if not current:
            continue
        current.weight = update.weight
        current.normal_min = update.normal_min
        current.normal_max = update.normal_max
        current.warn_min = update.warn_min
        current.warn_max = update.warn_max
        current.crit_min = update.crit_min
        current.crit_max = update.crit_max
        storage.save_threshold(
            update.key, update.weight, update.normal_min, update.normal_max,
            update.warn_min, update.warn_max, update.crit_min, update.crit_max,
        )
    logger.info("Thresholds updated by %s: %d parameter(s)", auth["username"], len(body.items))
    return {"updated": len(body.items)}


@app.post("/api/event-markers")
async def create_marker(body: EventMarkerRequest, token: str = Depends(get_token_param)) -> dict:
    auth_from_token(token)
    return storage.add_marker(body)


@app.post("/api/load-mode")
async def set_load_mode(body: LoadModeRequest, token: str = Depends(get_token_param)) -> dict:
    auth = auth_from_token(token)
    if auth["role"] != "admin":
        raise HTTPException(status_code=403, detail="Admin access required")
    simulator.burst_x10 = body.burst_x10
    logger.info("Burst mode set to x%s by %s", "10" if body.burst_x10 else "1", auth["username"])
    return {"burst_x10": simulator.burst_x10}


@app.post("/api/scenario")
async def set_scenario(body: ScenarioRequest, token: str = Depends(get_token_param)) -> dict:
    """Аварийный демо-сценарий: давление масла ↓, температуры ↑, вибрация ↑."""
    auth = auth_from_token(token)
    if auth["role"] != "admin":
        raise HTTPException(status_code=403, detail="Admin access required")
    simulator.force_emergency = body.active
    logger.info("Emergency scenario set to %s by %s", body.active, auth["username"])
    return {"active": simulator.force_emergency}


@app.get("/api/metrics")
async def get_metrics() -> dict:
    """Метрики сервиса: аптайм, подключения, хранилище, режим нагрузки."""
    row = storage.conn.execute("select count(*) as n from telemetry_point").fetchone()
    snap_row = storage.conn.execute("select count(*) as n from health_snapshot").fetchone()
    return {
        "status": "ok",
        "uptime_seconds": round(time.time() - _start_time, 1),
        "websocket_connections": len(hub.connections),
        "burst_mode": simulator.burst_x10,
        "ema_alpha": simulator.ema.alpha,
        "telemetry_points_stored": row["n"],
        "health_snapshots_stored": snap_row["n"],
        "retention_hours": RETENTION_HOURS,
        "parameters_count": len(PARAMETERS),
        "time": utc_now().isoformat(),
    }


@app.get("/api/export")
async def export_window(
    token: str = Depends(get_token_param),
    format: str = Query("csv", pattern="^(csv|pdf)$"),
    minutes: int = Query(15, ge=1, le=180),
    to: Optional[int] = None,
):
    auth_from_token(token)
    to_ms = to or dt_to_ms(utc_now())
    from_ms = to_ms - minutes * 60 * 1000
    rows = storage.export_rows(from_ms, to_ms)
    markers = storage.markers(from_ms, to_ms)

    if format == "csv":
        stream = io.StringIO()
        writer = csv.writer(stream)
        writer.writerow(["ts_utc", "param_key", "value", "quality"])
        for row in rows:
            writer.writerow([ms_to_dt(row["ts_ms"]).isoformat(), row["param_key"], row["value"], row["quality"]])
        return Response(
            content=stream.getvalue(),
            media_type="text/csv",
            headers={"Content-Disposition": f'attachment; filename="telemetry-{minutes}m.csv"'},
        )

    snapshots = [json.loads(row["payload"]) for row in storage.conn.execute(
        "select payload from health_snapshot where ts_ms between ? and ? order by ts_ms asc", (from_ms, to_ms)
    ).fetchall()]
    health_values = [item["healthIndex"] for item in snapshots] or [0]
    last = snapshots[-1] if snapshots else simulator.bootstrap()["current"]
    summary = {
        "window_from": ms_to_dt(from_ms).isoformat(),
        "window_to": ms_to_dt(to_ms).isoformat(),
        "health_avg": round(sum(health_values) / len(health_values), 1),
        "health_min": min(health_values),
        "health_max": max(health_values),
        "top_factors": last["topFactors"],
        "alerts": last["alerts"],
    }
    html_content = make_html_report(summary, markers)
    if _WEASYPRINT_AVAILABLE:
        try:
            pdf_bytes = _WeasyprintHTML(string=html_content).write_pdf()
            return Response(
                content=pdf_bytes,
                media_type="application/pdf",
                headers={"Content-Disposition": f'attachment; filename="report-{minutes}m.pdf"'},
            )
        except Exception as exc:
            logger.warning("WeasyPrint PDF generation failed (%s), falling back to HTML", exc)
    # Fallback: HTML-отчёт (открывается в новой вкладке, поддерживает Ctrl+P → PDF)
    return Response(
        content=html_content,
        media_type="text/html; charset=utf-8",
        headers={"Content-Disposition": f'inline; filename="report-{minutes}m.html"'},
    )


@app.websocket("/ws/telemetry")
async def telemetry_stream(websocket: WebSocket, token: str):
    try:
        auth_from_token(token)
    except HTTPException:
        await websocket.close(code=4401)
        return
    await hub.connect(websocket)
    if simulator.current_payload:
        await websocket.send_json({"type": "telemetry", "payload": simulator.current_payload})
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        hub.disconnect(websocket)
