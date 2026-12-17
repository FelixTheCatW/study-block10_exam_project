# Спецификация самостоятельной работы: ETL и BI-анализ активности репозиториев по GH Archive

> Получена от пользователя 16.12.2026. Сохранена как есть, без правок.

## 0. Назначение документа

Документ описывает источник данных, набор репозиториев, архитектуру ETL-пайплайна и перечень KPI для самостоятельной работы по блоку 10. Реализация выполняется на локальном Spark (`local`), без внешних API-ключей. Документ является входной спецификацией для Hermes: он должен написать программу, конфиги и артефакты строго по разделам ниже.

**Основной результат:** воспроизводимый ETL/BI-пайплайн `RAW → CLEAN/REJECTED → Quality Gate → Silver Parquet → Gold-витрины → KPI + PNG + HTML + final_report.json`.
**BI-результат:** сравнительный анализ активности выбранных репозиториев по темам, типам событий и времени, с drill-down и business_insights.

---

## 1. Источник данных: GH Archive

**URL-шаблон часового файла:**

```
https://data.gharchive.org/{YYYY}-{MM}-{DD}-{H}.json.gz
```

Пример: `https://data.gharchive.org/2025-01-01-10.json.gz` (10:00–10:59 UTC).

**Формат:** gzip-сжатый JSONL — одна строка = одно событие GitHub.

**Ключевые поля события:**

| Поле | Тип | Назначение |
|---|---|---|
| `id` | string | Уникальный ID события; ключ дедупликации |
| `type` | string | Тип события: `PushEvent`, `PullRequestEvent`, `IssuesEvent`, `IssueCommentEvent`, `PullRequestReviewEvent`, `PullRequestReviewCommentEvent`, `WatchEvent`, `ForkEvent`, `CreateEvent`, `ReleaseEvent`, `DeleteEvent` и др. |
| `created_at` | string (ISO-8601 UTC) | Время события; основа партиционирования и инкрементальности |
| `actor.id` / `actor.login` | int / string | Пользователь |
| `repo.id` / `repo.name` | int / string | Репозиторий в формате `owner/name` |
| `org.id` / `org.login` | int / string, nullable | Организация |
| `payload` | object (вложенный JSON; при некоторых парсерах — строка) | Детали события; предусмотреть безопасный парсинг и доступ к вложенным полям |

**Извлекаемые поля из `payload` (по типам событий):**

| Тип события | Поле `payload` | Смысл |
|---|---|---|
| `PushEvent` | `payload.size` | Число коммитов в push (nullable; при null — не учитывать в avg/sum, не отбрасывать событие) |
| `PullRequestEvent` | `payload.action` | `opened`, `closed`, `reopened`, `synchronize` и т.д. |
| `PullRequestEvent` | `payload.number` | Номер PR (ключ для join opened↔closed) |
| `PullRequestEvent` | `payload.pull_request.merged` | boolean; признак merge |
| `PullRequestEvent` | `payload.pull_request.merged_at` | Время merge (nullable) |
| `IssuesEvent` | `payload.action` | `opened`, `closed`, `reopened` и т.д. |
| `ReleaseEvent` | `payload.release.tag_name` | Тег релиза |
| `WatchEvent` / `ForkEvent` | — | Достаточно факта события |

**Рекомендуемое окно для работы:** 3 последовательных дня, по 2–4 часа в день, итого 6–12 файлов. Конфиг должен позволять задавать список файлов/дат произвольно.

**Правило отбора репозиториев по объёму:** после первичного Extract посчитать число событий на репозиторий за окно. Если у репозитория `< 50` событий — пометить `sparse: true`; он остаётся в данных, но исключается из сравнительных графиков (или выносится в отдельную пометку). Это предотвращает «пустые» столбцы в BI.

---

## 2. Список репозиториев и маппинг на темы

В GH Archive нет поля «тема», поэтому маппинг `repo.name → topic` задаётся конфигом `topics_mapping` (см. раздел 9). Темы: `ml`, `transformers`, `cnn`, `diffusion`.

### 2.1. Машинное обучение (тема `ml`)

| Репозиторий | Язык | Почему включён |
|---|---|---|
| `roboticcam/machine-learning-notes` | Jupyter Notebook | Учебные материалы и демо по ML; стабильный поток коммитов и issue |
| `josephmisiti/awesome-machine-learning` | — | Курируемый список; много PR/issue вокруг добавления ссылок |
| `firmai/financial-machine-learning` | Python | Нишевый курируемый список ML в финансах; устойчивые события |
| `ZuzooVn/machine-learning-for-software-engineers` | — | Учебный план; контраст «образовательный» vs «инструментальный» репозиторий |

### 2.2. ИИ-трансформеры (тема `transformers`)

| Репозиторий | Язык | Почему включён |
|---|---|---|
| `jadore801120/attention-is-all-you-need-pytorch` | Python | Эталонная реализация трансформера; учебно-исследовательский профиль |
| `BlinkDL/RWKV-LM` | Python | Альтернативная ветка (RWKV, гибрид RNN/трансформера); иной профиль активности |
| `chengchingwen/Transformers.jl` | Julia | Нишевая реализация; полезен для демонстрации `IssuesEvent` |
| `huggingface/transformers` | Python | Флагманский репозиторий; обеспечивает объём событий и разнообразие типов |

### 2.3. Свёрточные сети (тема `cnn`)

| Репозиторий | Язык | Почему включён |
|---|---|---|
| `karpathy/convnetjs` | JavaScript | Учебная CNN-библиотека; «лёгкий» профиль, много коммитов/issue |
| `utkuozbulak/pytorch-cnn-visualizations` | Python | Визуализация CNN; активные PR/issue |
| `pjreddie/darknet` | C | Тяжёлый фреймворк (YOLO); много Watch/Fork/Push, выраженный skew по типам |
| `lengstrom/fast-style-transfer` | Python (TF) | Прикладное применение CNN (перенос стиля) |

### 2.4. Генеративный ИИ / диффузионные модели (тема `diffusion`)

| Репозиторий | Язык | Почему включён |
|---|---|---|
| `lllyasviel/ControlNet` | Python | Один из самых заметных проектов в генеративном ИИ; всплески Watch/Fork/PR |
| `huggingface/diffusers` | Python | Библиотека диффузионных моделей; активная разработка фреймворка |

**Справочный инструмент (не объект анализа):** `ClickHouse/github-explorer` — готовый датасет и запросы по GH Archive; использовать только для сверки/справочника, в пайплайн не включать.

**Минимальный сбалансированный набор для запуска (если нужен компактный вариант):**
`roboticcam/machine-learning-notes`, `josephmisiti/awesome-machine-learning`, `jadore801120/attention-is-all-you-need-pytorch`, `BlinkDL/RWKV-LM`, `karpathy/convnetjs`, `pjreddie/darknet`, `lllyasviel/ControlNet`, `huggingface/transformers`.

**Важно:** для короткого окна (2–4 часа × 3 дня) часть нишевых репозиториев может дать 0 событий. Hermes должен вывести отчёт `repo_event_counts` за окно и применить правило `sparse` из раздела 1.

---

## 3. Архитектура пайплайна

```
Extract (скачивание .json.gz + SHA-256)
   ↓
RAW (сырые JSONL, без изменений)
   ↓
CLEAN / REJECTED (парсинг, извлечение полей, причины отклонений)
   ↓
Quality Gate (правила качества + журнал)
   ↓
Silver Parquet (дедупликация по id, партиционирование)
   ↓
Gold-витрины (daily_mart, repo_mart, topic_mart, actor_mart, pr_mart)
   ↓
KPI + PNG + HTML + final_report.json
```

Оркестратор: `Extract → Transform → Quality → Report`. При провале Quality шаг Report пропускается; формируются `alerts` и `run_summary`. Логи задач — `task_log`.

---

## 4. ETL по слоям

### 4.1. Extract и RAW

- Скачать файлы по URL-шаблону в `data/raw/{YYYY-MM-DD}/{H}.json.gz`.
- Для каждого файла посчитать SHA-256 и записать в `checkpoint` (файл + хеш + статус).
- Если файл уже в checkpoint с тем же SHA-256 — NOOP (не обрабатывать повторно).
- RAW-слой: сохранить исходный JSONL (распакованный) или ссылку на `.json.gz`; RAW не модифицируется.

### 4.2. CLEAN / REJECTED

Для каждой строки:

1. Распарсить JSON. Ошибка парсинга → REJECTED с причиной `parse_error`.
2. Проверить обязательные поля: `id`, `type`, `created_at`, `repo.name`, `actor.login`. Отсутствие → REJECTED с причиной `missing_required_field:<field>`.
3. Проверить `created_at`: парсится как timestamp, попадает в ожидаемое окно (допуск ±1 час). Иначе → REJECTED `invalid_timestamp`.
4. Проверить `type` по допустимому множеству. Иначе → REJECTED `unknown_event_type`.
5. Извлечь производные поля: `event_date` (дата из `created_at`), `event_hour`, `event_month` (`YYYY-MM`), `payload_size` (для PushEvent), `pr_action`, `pr_number`, `pr_merged`, `pr_merged_at`, `issue_action`, `release_tag`.
6. Нормализовать `repo.name` (trim, lower? — не менять регистр, но trim).
7. Записать в CLEAN (JSONL/Parquet) и REJECTED (JSONL с полем `reject_reason`).

**Правила null-обработки:** `payload.size = null` у PushEvent — событие остаётся, поле null, в `avg`/`sum` не участвует. `pr_merged_at = null` — допустимо.

### 4.3. Quality Gate

Правила (пороговые значения задаются в конфиге):

| Правило | Условие прохождения | Действие при провале |
|---|---|---|
| Доля REJECTED | `rejected / total <= 0.05` | alert, Quality = FAIL |
| Уникальность `id` | дубликатов `id` в CLEAN = 0 (или дедуп выполнен) | alert |
| Полнота обязательных полей | null-доля по `repo.name`, `actor.login`, `created_at` <= 0.01 | alert |
| Разумность `payload.size` | нет отрицательных; доля `> 1000` <= 0.001 | warning |
| Непустой результат | CLEAN count > 0 | Quality = FAIL |
| Окно времени | все `created_at` в ожидаемом диапазоне | warning/FAIL по конфигу |

Журнал Quality Gate: `quality_log.json` (правило, значение, порог, статус). При FAIL — Report пропускается.

### 4.4. Silver Parquet

- Дедупликация по `id` (окно `row_number() over (partition by id order by created_at)` = 1).
- Партиционирование: `partitionBy("event_month")` (аналог `order_month` из 10.6). Допустимо также `event_date` — выбрать одно и зафиксировать в конфиге.
- Режим записи: `overwrite` для полной пересборки, `append` для инкрементального добавления нового месяца/дня (проверить, что партиция ещё не записана, иначе NOOP).
- Схема Silver: `id, type, created_at, event_date, event_hour, event_month, actor_id, actor_login, repo_id, repo_name, org_login, topic, payload_size, pr_action, pr_number, pr_merged, pr_merged_at, issue_action, release_tag`.

### 4.5. Gold-витрины

| Витрина | Гранулярность | Содержимое |
|---|---|---|
| `daily_mart` | `event_date` × `topic` | total_events, push_events, pr_events, issue_events, watch_events, fork_events, distinct_repos, distinct_actors, commits_sum (sum payload_size) |
| `repo_mart` | `repo_name` × `event_date` | total_events, noise_ratio, discussion_ratio, pr_opened, pr_merged, merge_rate, avg_commit_size, watch_events, fork_events, distinct_actors |
| `topic_mart` | `topic` × `event_date` | total_events, доля темы, top_repo, distinct_repos, distinct_actors, commits_sum |
| `actor_mart` | `actor_login` × `topic` | total_events, push_events, pr_events, issue_events, rank_in_topic |
| `pr_mart` | `repo_name` × `pr_number` | opened_at, merged_at, merge_days, merged (bool), topic |

Все витрины — Parquet в `data/gold/`.

---

## 5. Инкрементальность, checkpoint, восстановление

- `checkpoint.json`: список обработанных файлов с `sha256`, `status` (`done`/`failed`/`noop`), `rows_clean`, `rows_rejected`, `processed_at`.
- Повторный запуск: файлы со статусом `done` и совпадающим SHA-256 → NOOP.
- Имитация сбоя: файл скачан, но парсинг упал → статус `failed`; при следующем запуске обрабатывается заново; в `run_summary` фиксируется восстановление.
- Инкрементальное добавление месяца: если партиция `event_month` уже есть в Silver — `append` только новых `id` (или NOOP, если новых нет); иначе `overwrite` партиции.
- `orders_master без дублей` из 10.2 аналог: Silver без дублей по `id`, проверка `count(distinct id) = count(*)`.

---

## 6. DWH-модель

- **Факт:** `fact_events` — одна строка = одно событие (гранулярность «одно событие — одна запись»).
- **Измерения:**
  - `dim_event_type` (`type`, категория: push / pr / issue / watch / fork / release / other);
  - `dim_repo` (`repo_id`, `repo_name`, `topic`);
  - `dim_actor` (`actor_id`, `actor_login`);
  - `dim_date` (`event_date`, `day_of_week`, `hour`, `month`);
  - `dim_topic` (`topic`).
- Связи: `fact_events.repo_id → dim_repo`, `actor_id → dim_actor`, `event_date → dim_date`, `type → dim_event_type`.

---

## 7. Оркестрация

DAG: `Extract → Transform → Quality → Report`.

- Контекст `context` передаётся между задачами (пути, счётчики, статусы).
- `task_log.jsonl`: `task`, `started_at`, `finished_at`, `status`, `details`.
- `alerts.json`: список предупреждений/ошибок (например, отрицательный `payload_size`, превышение доли REJECTED, sparse-репозитории).
- `run_summary.json`: итог запуска (файлы, строки, статусы, длительности).
- Report пропускается при `Quality = FAIL`.
- Предупреждение при отрицательной стоимости из 10.10 аналог: предупреждение при `payload_size < 0` или `payload_size > 1000`.

---

## 8. KPI

### 8.1. Четыре KPI-карточки руководителя

| KPI | Формула | Визуал |
|---|---|---|
| **Development Pulse** | `sum(payload_size) WHERE type='PushEvent' / число дней` | Area-график + карточка с WoW-дельтой |
| **Community Engagement** | `count(type IN ('PullRequestEvent','IssuesEvent','IssueCommentEvent','PullRequestReviewEvent')) / count(*)` | Gauge / donut |
| **Contributor Breadth** | `countDistinct(actor_login) / (count(*) / 1000)` | Карточка + sparkline по дням |
| **Topic Momentum** | `(events_week_N − events_week_N−1) / events_week_N−1` по темам | Slope / bump chart |

### 8.2. Signature-метрики (для drill-down)

| Метрика | Формула | Приём Spark |
|---|---|---|
| **Noise Ratio** | `count(PushEvent) / count(*)` | `groupBy(repo_name).agg(sum(when(type='PushEvent',1).otherwise(0))/count(*))` |
| **Discussion Ratio** | `count(IssuesEvent + IssueCommentEvent + PullRequestReviewEvent) / count(*)` | `groupBy` + `when` |
| **PR Merge Rate** | `count(PullRequestEvent action='closed' AND pr_merged=true) / count(PullRequestEvent action='opened')` | `groupBy(repo_name)` + `when` по `pr_action`/`pr_merged` |
| **PR Merge Velocity** | `percentile_approx(merge_days, 0.5)`; `merge_days = datediff(merged_at, opened_at)` | CTE opened↔closed + join по `(repo_name, pr_number)` |
| **Commit Size** | `avg(payload_size) WHERE type='PushEvent'` | `groupBy` + `avg` (null игнорировать) |
| **Star Velocity** | `count(WatchEvent) / дни` | `groupBy(event_date)` + `lag` |
| **Fork-to-PR Conversion** | `count(PullRequestEvent action='opened') / count(ForkEvent)` | два `count` + деление (защита от 0) |
| **Activity Concentration** | `sum(events top-10 actors) / count(*)` | оконная `RANK()` по акторам + `sum` top-10 |
| **Release Cadence** | `count(ReleaseEvent)` в месяц | `groupBy(date_trunc('month', created_at))` |

### 8.3. Визуализации (PNG)

1. Heatmap «день недели × час» (`pivot` по `dayofweek` × `hour`).
2. Pareto-диаграмма топ-20 акторов + накопленная доля.
3. Slope / bump chart тем по неделям (Topic Momentum).
4. Воронка участия: Watch → Fork → PR opened → PR merged.
5. Stacked area по типам событий по дням.
6. Small multiples: спарклайны 6 репозиториев рядом.

Минимум для отчёта: 2 PNG (например, heatmap и Pareto или slope chart), плюс KPI-карточки в HTML.

### 8.4. Привязка KPI к витринам

| Витрина | KPI |
|---|---|
| `daily_mart` | Development Pulse, Star Velocity, total_events, distinct_repos, distinct_actors |
| `repo_mart` | Noise Ratio, Discussion Ratio, PR Merge Rate, Commit Size, Release Cadence, Activity Concentration |
| `topic_mart` | Topic Momentum, доля темы, top_repo |
| `actor_mart` | Contributor Breadth, Pareto top-20 |
| `pr_mart` | PR Merge Velocity, Fork-to-PR Conversion, воронка |

---

## 9. Конфиги и артефакты

**`pipeline_config.json` (скелет):**

```json
{
  "source": {
    "base_url": "https://data.gharchive.org/",
    "files": ["2025-01-01-10.json.gz", "2025-01-01-11.json.gz"]
  },
  "window": {"start": "2025-01-01T10:00:00Z", "end": "2025-01-01T12:00:00Z"},
  "paths": {
    "raw": "data/raw",
    "clean": "data/clean",
    "rejected": "data/rejected",
    "silver": "data/silver",
    "gold": "data/gold",
    "reports": "reports"
  },
  "partition_by": "event_month",
  "quality_thresholds": {
    "max_rejected_ratio": 0.05,
    "max_null_ratio_required": 0.01,
    "max_large_payload_ratio": 0.001
  },
  "topics_mapping": {
    "roboticcam/machine-learning-notes": "ml",
    "josephmisiti/awesome-machine-learning": "ml",
    "firmai/financial-machine-learning": "ml",
    "ZuzooVn/machine-learning-for-software-engineers": "ml",
    "jadore801120/attention-is-all-you-need-pytorch": "transformers",
    "BlinkDL/RWKV-LM": "transformers",
    "chengchingwen/Transformers.jl": "transformers",
    "huggingface/transformers": "transformers",
    "karpathy/convnetjs": "cnn",
    "utkuozbulak/pytorch-cnn-visualizations": "cnn",
    "pjreddie/darknet": "cnn",
    "lengstrom/fast-style-transfer": "cnn",
    "lllyasviel/ControlNet": "diffusion",
    "huggingface/diffusers": "diffusion"
  },
  "sparse_threshold": 50
}
```

**Артефакты:** `checkpoint.json`, `quality_log.json`, `task_log.jsonl`, `alerts.json`, `run_summary.json`, `metrics_dictionary.json`, `dashboard_spec.json`, `report_config.json`, `final_report.json`, `bi_report.html`, PNG-файлы, `timings.csv`, `project_readiness.json`.

---

## 10. Проверки согласованности (3 проверки)

1. **Count:** число событий в CLEAN (после дедупликации) = числу строк в Silver = сумме `total_events` по Gold-витринам за то же окно.
2. **Сумма метрики:** `sum(payload_size)` по PushEvent в Silver = сумме `commits_sum` в `daily_mart` (и в `topic_mart`).
3. **Уникальность/измерения:** `count(distinct repo_name)` в Silver = числу репозиториев в `dim_repo`; дублей `id` в Silver = 0.

Результаты — в `final_report.json` с полями `check`, `expected`, `actual`, `status`.

---

## 11. Соответствие пунктам 10.1–10.12

| Пункт | Что закрывает документ |
|---|---|
| 10.1 | RAW → CLEAN/REJECTED, причины отклонений, Quality Gate + журнал, схема «факт—измерения», первая витрина, KPI + 2 графика, каталог артефактов |
| 10.2 | `pipeline_config.json`, 6 дневных пакетов (файлов), checkpoint, SHA-256, инкремент, NOOP, имитация сбоя, Silver без дублей, сверка |
| 10.3 | Гранулярность «одно событие — одна запись», `dim_*`, `fact_events`, `daily_mart`, BI-отчёт |
| 10.4 | SparkSession local, read JSON/Parquet, schema, select/filter/withColumn, count/show, groupBy, join, temp view + Spark SQL |
| 10.5 | Temp view, WHERE, GROUP BY, JOIN, CTE, оконная RANK(), итоговая таблица + график |
| 10.6 | Bronze/Silver/Gold, `partitionBy("event_month")`, overwrite vs append, инкремент месяца, чтение одной партиции, KPI |
| 10.7 | lazy, explain(), repartition(), cache()/unpersist(), broadcast join по `dim_repo`, skew по `type`, `timings.csv`, оговорка о малом датасете |
| 10.8 | Словарь метрик, 4 KPI руководителя, витрины daily/repo/topic, `metrics_dictionary.json`, `dashboard_spec.json` |
| 10.9 | `report_config` (период/тема/репозиторий), фильтры, KPI-карточки, 2 PNG, drill-down по лидирующей теме/репозиторию, `business_insights`, `bi_report.html` |
| 10.10 | DAG Extract → Transform → Quality → Report, context, task_log, alerts, run_summary, пропуск Report при FAIL Quality, предупреждение на отрицательный `payload_size` |
| 10.11 | PROJECT_BRIEF, ARCHITECTURE, DATA_CONTRACT.json, baseline_kpi.json, ACCEPTANCE_CRITERIA.md (5 критериев), README, DEFENSE_PLAN, project_readiness.json |
| 10.12 | Финальная сборка RAW → CLEAN → Quality → Spark → Silver Parquet → Gold → KPI + PNG + HTML + README + final_report.json; 3 проверки согласованности |

---

## 12. Оговорки для Hermes

- Датасет малый; выводы об ускорении от `repartition`/`broadcast` не доказываются на таком объёме — фиксировать это в README и `timings.csv` (как в 10.7).
- `payload` может прийти как объект или строка — реализовать безопасный парсер с fallback.
- Деление в KPI защищать от нуля (возвращать null/0 и помечать в отчёте).
- Для `sparse`-репозиториев не строить сравнительные столбцы, но оставлять в данных и помечать в `alerts.json`.
- Все пути и пороги — из `pipeline_config.json`, без хардкода.
- Отчёт `bi_report.html` должен открываться локально без внешних CDN (встроить CSS/JS или использовать локальные файлы).
