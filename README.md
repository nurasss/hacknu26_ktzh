# Locomotive Digital Twin MVP

Python-first MVP «цифрового двойника» локомотива: живая телеметрия, индекс здоровья, факторы деградации, алерты, replay за 5–30 минут, отметки событий, настройка порогов и экспорт CSV/PDF.

## Что включено

- **Поток WebSocket** 1 Гц с EMA-сглаживанием сигнала (`alpha=0.25`) и экспоненциальным backoff при переподключении
- **Симулятор телеметрии** — 15 параметров, режим нагрузки x10 (admin-only)
- **Индекс здоровья 0–100** с прозрачной формулой, штрафами за алерты и top-5 факторов с % вклада в деградацию
- **Один экран «Кабина»**:
  - SVG-датчик индекса здоровья с цветовой индикацией
  - Факторы деградации с процентным вкладом каждого
  - Карточки ключевых сигналов (6 параметров)
  - Панель алертов с рекомендациями
  - Графики трендов с подсказками (hover tooltip + вертикальный крестик)
  - Упрощённая схема участка пути
- **Клавиатурный зум графиков**: `+` / `-` для переключения временного окна
- **Replay / история** из SQLite с удержанием 72 часа
- **Персистентность порогов**: изменения через UI сохраняются в БД и применяются после перезапуска
- **Метрики сервиса**: `/api/metrics` — аптайм, число подключений, объём БД
- **Экспорт** CSV и PDF за выбранное окно
- Роли: `admin / admin123` · `viewer / viewer123`

## Run locally

```bash
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install -r requirements.txt
uvicorn app.main:app --reload
```

Open `http://127.0.0.1:8000`.

If you see warnings like `Unsupported upgrade request` or `No supported WebSocket library detected`, reinstall dependencies from [requirements.txt](/Users/nuras/Desktop/ktzh/requirements.txt). The project now pins `websockets`, which FastAPI/Uvicorn uses for the `/ws/telemetry` live stream.

## Run with Docker Compose

```bash
docker compose up --build
```

If Docker is available, the app will be exposed on `http://127.0.0.1:8000` and persist demo data in `./data`.

## API surface

| Метод | Путь | Описание |
|-------|------|----------|
| `POST` | `/api/login` | Получить токен |
| `GET` | `/api/bootstrap?token=` | Начальное состояние дашборда |
| `GET` | `/api/history?token=&minutes=15` | Исторические данные (1–180 мин) |
| `GET` | `/api/config/thresholds?token=` | Текущие пороги и веса |
| `PUT` | `/api/config/thresholds?token=` | Обновить пороги (admin, персистентно) |
| `POST` | `/api/event-markers?token=` | Добавить отметку события |
| `POST` | `/api/load-mode?token=` | Включить/выключить режим x10 (admin) |
| `GET` | `/api/export?token=&format=csv\|pdf&minutes=15` | Экспорт отчёта |
| `GET` | `/api/health` | Health-check (без аутентификации) |
| `GET` | `/api/metrics` | Метрики сервиса: аптайм, подключения, БД |
| `WS` | `/ws/telemetry?token=` | Поток телеметрии в реальном времени |

**Swagger / OpenAPI**: после запуска доступен по адресу [http://127.0.0.1:8000/docs](http://127.0.0.1:8000/docs)

## Формула индекса здоровья

**Шаг 1 — EMA-сглаживание** (alpha = 0.25):
```
value_smooth[t] = 0.25 × value_raw[t] + 0.75 × value_smooth[t-1]
```

**Шаг 2 — Нормировка параметра** в оценку `score_p ∈ [0..1]`:
- `WINDOW`: 1.0 в нормальном диапазоне, линейно убывает до 0 на критичных границах
- `HIGH_BAD`: 1.0 ≤ normalMax, убывает выше (буксование, вибрация)
- `LOW_BAD`: 1.0 ≥ normalMin, убывает ниже (уровень топлива, КПД)

**Шаг 3 — Взвешенный индекс**:
```
HI = round(100 × Σ(weight_p × score_p) / Σ(weight_p))
HI = max(0, HI − alert_penalties)
```

**Штрафы за алерты**: `CRIT` → −20, `WARN` → −5

**Состояния**: `НОРМА` ≥ 75 · `ВНИМАНИЕ` 45–74 · `КРИТИЧНО` < 45

**Top-5 факторов** — параметры с наибольшим `impact_p = weight_p × (1 − score_p) × 100`, % вклада виден в UI.

## Demo flow

1. Войти как `admin / admin123`.
2. Наблюдать живой дашборд — обновление раз в секунду, EMA сглаживает шум.
3. Навести курсор на график — всплывает tooltip с точными значениями и вертикальный крестик.
4. Нажать `+` / `-` для зума временного окна (или выбрать из списка).
5. Включить `Нагрузка x10` — симуляция всплеска, наблюдать изменение индекса здоровья.
6. Переключиться в `Replay`, двигать слайдер, сравнивать тренды.
7. Добавить отметку события.
8. Открыть `Экспорт`, скачать CSV или PDF.
9. Проверить `/api/metrics` и `/docs` в браузере.

## Architecture sketch

> **Примечание:** текущая реализация — **монолитный MVP** (один процесс, один файл). Вся логика — симулятор, scoring, хранилище, REST API и WebSocket — запущена вместе. Это сделано намеренно для скорости разработки и удобства демо.

### Текущий MVP (монолит)

```mermaid
flowchart LR
  SIM[Telemetry simulator] --> CALC[Health scoring + alerts]
  CALC --> DB[(SQLite history)]
  CALC --> WS[WebSocket push]
  DB --> API[REST API]
  API --> UI[Cabin dashboard]
  WS --> UI
```

### Целевая production-архитектура

```mermaid
flowchart LR
  HW[Locomotive sensors] -->|TCP/MQTT| INGEST[Ingest service]
  INGEST -->|deduplicate / validate| QUEUE[(Message queue\nKafka / RabbitMQ)]
  QUEUE --> SCORING[Scoring service\nEMA + health index]
  SCORING --> TSDB[(Time-series DB\nTimescaleDB / InfluxDB)]
  SCORING --> WS[WebSocket gateway]
  TSDB --> API[REST API service]
  API --> UI[Cabin dashboard]
  WS --> UI
  API --> EXPORT[Export service\nPDF / CSV]
```

## Соответствие критериям оценки

| Критерий | Требование | Реализовано | Примечание |
|----------|-----------|-------------|------------|
| **Поток данных** | Приём телеметрии в реальном времени | ✅ WebSocket 1 Гц (burst 10 Гц) | `/ws/telemetry`, EMA α=0.25 |
| **Буферизация** | Буфер входящих пакетов | ✅ `deque(maxlen=900)` в памяти | 900 точек ≈ 15 мин |
| **Сглаживание** | Фильтрация шума сигнала | ✅ EMA per-parameter, α=0.25 | `EMAFilter.smooth_all()` |
| **Дедупликация** | Защита от повторных пакетов | ✅ UNIQUE INDEX + INSERT OR IGNORE | `_last_ts_ms` guard + DB-уровень |
| **Валидация** | Обрезка выбросов, NaN/Inf | ✅ `validate_telemetry()` | Clip к `[crit_min, crit_max]` |
| **Хранение** | Персистентность истории | ✅ SQLite, удержание 72 ч | `telemetry_point`, `health_snapshot` |
| **Индекс здоровья** | Агрегация + формула | ✅ `HI = round(100 × Σ(w·score)/Σw) − штрафы` | 15 параметров, 3 направления |
| **Алерты** | Детекция аномалий | ✅ CRIT/WARN по score < 0.25/0.55 | Штраф −20/−5 к HI |
| **Top-5 факторов** | Объяснимость деградации | ✅ `impact = w × (1−score) × 100` | Виден % в UI |
| **Replay** | Воспроизведение истории | ✅ Слайдер + `snapshot_at(to_ms)` | `livePayload` для мгновенного возврата |
| **Настройка порогов** | Без перекомпиляции, персистентно | ✅ PUT /api/config/thresholds → SQLite | 7 полей × 15 параметров |
| **Роли доступа** | Разграничение admin/viewer | ✅ JWT-подобный токен, TTL 8 ч, logout | Admin: пороги + burst mode |
| **Экспорт CSV** | Скачивание данных | ✅ `attachment` CSV | `/api/export?format=csv` |
| **Экспорт PDF** | Отчёт документом | ✅ WeasyPrint → настоящий PDF | Fallback: HTML+print при отсутствии pango |
| **Event markers** | Отметки событий | ✅ POST /api/event-markers | Видны на графике и в PDF |
| **Метрики сервиса** | Observability | ✅ `/api/metrics` | Аптайм, WS, БД, burst, EMA α |
| **Адаптивный UI** | Mobile/desktop | ✅ CSS Grid + media queries | ≤1100px / ≤720px |
| **Архитектура** | Backend-логика | ⚠️ Монолитный MVP (один процесс) | Подходит для демо; для prod — разделить Simulator → отдельный сервис |
# hacknu26_ktzh
