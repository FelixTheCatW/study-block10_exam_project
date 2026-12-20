# Итоговая работа блока 10 — ETL и BI по GH Archive

Программа строит аналитический конвейер по открытому потоку событий GitHub (GH Archive):
скачивает часовые архивы, чистит и проверяет их, собирает слой Silver, модель данных «звезда»
и витрины в Spark SQL, считает метрики, рисует графики и собирает автономные HTML-отчёты.
Дополнительно есть отчёт по одному репозиторию и запуск всего цикла «под ключ» для произвольного
репозитория и окна дат.

![Обзор проекта](docs/schemes/06_overview.png)

Документы проекта: [спецификация](docs/spec_gh_archive_etl_bi.md),
[план работ и журнал решений](docs/plan.md), [PROJECT_BRIEF](docs/PROJECT_BRIEF.md),
[ARCHITECTURE](docs/ARCHITECTURE.md), [DATA_DICTIONARY](docs/DATA_DICTIONARY.md),
[DATA_CONTRACT.json](docs/DATA_CONTRACT.json), [ACCEPTANCE_CRITERIA](docs/ACCEPTANCE_CRITERIA.md),
[DEFENSE_PLAN](docs/DEFENSE_PLAN.md), [SCHEMA_PROMPT](docs/SCHEMA_PROMPT.md),
[схемы-иллюстрации](docs/schemes/README.md). Единый конфиг — [configs/pipeline_config.json](configs/pipeline_config.json).

## Что делает программа: этапы

Пайплайн — это DAG из 9 стадий; оркестратор ведёт журнал, замеры времени и алерты.

| Этап | Модуль | Что делает | Результат |
|---|---|---|---|
| Extract | [src/extract.py](src/extract.py) | скачивает часовые файлы GH Archive (`YYYY-MM-DD-H.json.gz`) по окну из конфига, считает SHA-256, ведёт манифест; повторный запуск — NOOP без сети | `data/raw/YYYY-MM-DD/H.json.gz`, `data/raw/raw_manifest.json` |
| Transform | [src/transform.py](src/transform.py) | очистка и приведение типов: разбор JSON со схемой, отбор целевых репозиториев, расчёт базовых признаков (`event_date`, `event_hour`, `event_month`), разворот `payload` в плоские признаки; распределение строк в CLEAN и REJECTED с причиной отклонения; checkpoint по SHA-256 (идемпотентность, NOOP) | `data/clean/` (Parquet), `data/rejected/` (JSONL), `state/checkpoint.json` |
| Data Quality Gate | [src/quality.py](src/quality.py) | проверки качества: дубли ID, пропуски обязательных полей, корректность диапазонов и дат, непустой CLEAN, доля отклонённых в пределах порога; журнал качества и алерты; при FAIL конвейер останавливается до сборки отчёта | `reports/quality_log.json`, `reports/alerts.json` |
| Silver | [src/silver.py](src/silver.py) | дедупликация CLEAN по `id`, запись Parquet с партициями `event_month` (dynamic overwrite затронутых месяцев) | `data/silver/event_month=YYYY-MM/` |
| Gold: DWH и витрины | [src/dwh.py](src/dwh.py), [src/marts.py](src/marts.py) | строит модель «звезда» (`fact_events` + 5 измерений) и 5 витрин на Spark SQL поверх Silver | `data/gold/dwh/`, `data/gold/<mart>/` |
| Reconcile | [src/reconcile.py](src/reconcile.py) | 3 сверки: количество строк CLEAN = Silver = витрины; сумма коммитов PushEvent = витрины; репозитории и уникальность `id` | `reports/final_report.json` |
| Metrics | [src/metrics.py](src/metrics.py) | 4 KPI и 9 signature-метрик, словарь метрик с формулами и оговорками, замер перекоса по `type` | `reports/baseline_kpi.json`, `reports/metrics_dictionary.json`, `reports/skew_by_type.json` |
| Charts | [src/charts.py](src/charts.py) | 4 графика: heatmap «день недели × час», Pareto акторов, slope долей тем, воронка Watch → Fork → PR → merge | `reports/charts/*.png` |
| Report | [src/report.py](src/report.py) | автономный BI-отчёт (KPI-карточки, таблицы, инсайты, PNG в base64), машинное описание дашборда | `reports/bi_report.html`, `dashboard_spec.json`, `business_insights.json`, `report_config.json` |

![Пайплайн слоёв](docs/schemes/03_pipeline.png)

Оркестратор — [src/orchestrator.py](src/orchestrator.py): `reports/task_log.jsonl`, `run_summary.json`,
`timings.csv`, `alerts.json`; при FAIL Data Quality Gate стадии после quality помечаются `skipped`, отчёт
не собирается, статус `quality_failed`.

### Transform: очистка и подготовка данных

Transform читает **RAW** (неизменяемые часовые пакеты GH Archive) и превращает их в две таблицы:
**CLEAN** — принятые строки и **REJECTED** — отклонённые строки с **причиной отклонения**. Исходники
не изменяются; повторный запуск даёт тот же результат (идемпотентность). Роль **STAGING** (данные,
прочитанные без исправлений) выполняет слой RAW и манифест: отдельный каталог staging в проекте
не выделяется.

Порядок очистки:

1. чтение пакета JSON с явной схемой (`PERMISSIVE`): битая строка не роняет задачу, а попадает в
   REJECTED с причиной `parse_error`;
2. отбор области анализа — строки репозиториев из `topics_mapping` (остальные отбрасываются);
3. **приведение типов** и расчёт **базовых признаков**: `created_at` → timestamp UTC, `event_date`,
   `event_hour`, `event_month`; числовые id; boolean-флаг merge;
4. разворот вложенного `payload` в плоские поля: коммиты (`payload_size`), PR (`pr_action`, `pr_number`,
   `pr_merged`, `pr_merged_at`, `pr_created_at`), issues (`issue_action`, `issue_number`,
   `issue_created_at`), ревью (`review_state`), релизы (`release_tag`);
5. контроль обязательных полей и допустимых значений: `missing_required_field:<поле>`,
   `invalid_timestamp`, `unknown_event_type` — такие строки откладываются в REJECTED с причиной;
6. запись CLEAN в Parquet и REJECTED в JSONL, обновление **checkpoint** по SHA-256 пакета.

**Инкрементальная обработка и восстановление после сбоя:** checkpoint хранит SHA-256 каждого
обработанного пакета (а не только имя файла); повторный запуск без новых или изменённых пакетов —
**NOOP**, обрабатываются только новые или изменённые файлы (`--simulate-failure` имитирует сбой;
пакет без отметки в checkpoint обрабатывается заново при следующем запуске).

### Data Quality Gate: контроль качества и журнал

**Data Quality Gate** стоит между Transform и загрузкой (Load) в Silver/DWH: если проверка не
пройдена, публиковать отчёт нельзя — стадия Report и последующие не выполняются, статус запуска
`quality_failed`. Правила те же по смыслу, что в уроках блока 10: нет повторов ID, нет недопустимых
пропусков, значения в корректных диапазонах, даты внутри окна, CLEAN не пуст и доля отклонённых
строк в пределах порога.

| Правило | Что проверяет | Статус при нарушении |
|---|---|---|
| `clean_not_empty` | CLEAN не пуст — есть данные для витрин и отчёта | FAIL |
| `rejected_ratio` | баланс «прочитано → CLEAN + REJECTED»: доля REJECTED не выше порога из конфига | FAIL |
| `duplicate_ids` | нет повторяющихся `id` в CLEAN | WARN |
| `null_ratio_required` | доля пустых обязательных значений (`repo_name`, `actor_login`, `created_at`) в пределах порога | WARN |
| `payload_size_sane` | размер пуша не отрицательный и доля «подозрительно больших» не выше порога | WARN |
| `time_window` | все события попадают в окно из конфига | WARN |

Результат каждой проверки пишется в **журнал качества** `reports/quality_log.json` (правило, значение,
порог, статус PASS/WARN/FAIL), предупреждения и провалы — в **журнал алертов** `reports/alerts.json`.
WARN не останавливает конвейер, FAIL останавливает; счётчики CLEAN/REJECTED в том же журнале
показывают, что прочитанное в области анализа распределено между CLEAN и REJECTED без потерь.

## Модель данных

### RAW → CLEAN/REJECTED → Silver

- **RAW** — исходные часовые gz-JSONL файлы GH Archive и манифест (URL, размер, SHA-256).
- **REJECTED** — отклонённые строки с причиной: `parse_error`, `missing_required_field:<поле>`,
  `invalid_timestamp`, `unknown_event_type`; поля: `id`, `type`, `created_at`, `repo_name`,
  `actor_login`, `reject_reason`, `raw`, `_file`.
- **CLEAN / Silver** — 23 колонки, одна строка = одно событие. Silver дополнительно дедуплицирован
  по `id` и партиционирован по месяцу события.

Поля CLEAN/Silver и зачем они выбраны:

| Группа | Поля | Зачем |
|---|---|---|
| Идентификация и время | `id`, `type`, `created_at`, `event_date`, `event_hour`, `event_month` | `id` — ключ события и защита от дублей; `created_at` — точное время UTC; `event_date`/`event_hour` — группировки по дням и heatmap «день × час»; `event_month` — ключ партиционирования Silver |
| Кто и где | `actor_id`, `actor_login`, `repo_id`, `repo_name`, `org_login`, `topic` | числовые ID — стабильные ключи измерений, логины/имя репозитория — для отображения и витрин; `org_login` — задел для анализа организаций; `topic` — тема репозитория из конфига, денормализована для прямого соединения с `dim_topic` |
| Объём работы | `payload_size` | для PushEvent — число коммитов в пуше (`payload.size`); источник метрик коммитов и среднего размера пуша; у остальных событий null, чтобы средние не искажались |
| Жизненный цикл PR | `pr_action`, `pr_number`, `pr_merged`, `pr_merged_at`, `pr_created_at`, `review_state` | `pr_action` — открытие/закрытие/переоткрытие; `pr_number` — ключ PR (заполнен также у PullRequestReviewEvent и PullRequestReviewCommentEvent); `pr_merged`/`pr_merged_at` — факт и время merge; `pr_created_at` — время создания PR, чтобы считать время жизни и для PR, открытых до окна; `review_state` — исходы ревью |
| Issues | `issue_action`, `issue_number`, `issue_created_at` | `issue_number` связывает IssuesEvent и IssueCommentEvent; `issue_created_at` — точка отсчёта для времени первого ответа и воронки по issues |
| Релизы | `release_tag` | тег релиза для графика звёзд/релизов и метрики частоты релизов |

### DWH: звезда/снежинка

`fact_events` — то же, что Silver (гранулярность «одно событие = строка», 23 колонки), плюс 5
измерений. Ветка снежинки: `dim_repo.topic → dim_topic.topic`; в факте `topic` продублирован для
прямого соединения с `dim_topic`.

| Таблица | Ключ | Поля | Зачем |
|---|---|---|---|
| `fact_events` | `id` | 23 колонки Silver | все события целевых репозиториев |
| `dim_event_type` | `type` | `type`, `category` | справочник типов → категории `push`, `pr`, `issue`, `watch`, `fork`, `release`, `other`; убирает `CASE` из запросов |
| `dim_repo` | `repo_id` | `repo_id`, `repo_name`, `topic` | справочник репозиториев и их тем |
| `dim_actor` | `actor_id` | `actor_id`, `actor_login`, `is_bot` | справочник авторов; `is_bot` (логин оканчивается на `[bot]` или `-bot`) позволяет отделять ботов |
| `dim_date` | `event_date` + `hour` | `event_date`, `hour`, `day_of_week`, `month` | календарь в гранулярности «дата × час» для heatmap и анализа будней/выходных |
| `dim_topic` | `topic` | `topic` | справочник тем (`ml`, `transformers`, `cnn`, `diffusion` — задаются конфигом) |

Ключи соединения: `fact_events.type → dim_event_type.type`, `repo_id → dim_repo.repo_id`,
`actor_id → dim_actor.actor_id`, `(event_date, event_hour) → dim_date(event_date, hour)`,
`fact_events.topic → dim_topic.topic`, `dim_repo.topic → dim_topic.topic`.

![Звезда DWH](docs/schemes/01_star_dwh.png)

### Gold-витрины

5 витрин отвечают на типовые вопросы; у каждой своя гранулярность и набор мер.

| Витрина | Гранулярность | Поля (меры) | Зачем |
|---|---|---|---|
| `daily_mart` | `event_date × topic` | `total_events`, `push_events`, `pr_events`, `issue_events`, `watch_events`, `fork_events`, `distinct_repos`, `distinct_actors`, `commits_sum` | дневная динамика по темам: объём активности, структура событий, коммиты, широта участников |
| `repo_mart` | `repo_name × event_date` | `topic`, `total_events`, `noise_ratio`, `discussion_ratio`, `pr_opened`, `pr_merged`, `merge_rate`, `avg_commit_size`, `watch_events`, `fork_events`, `distinct_actors` | сравнение репозиториев по качеству активности: доля шумных push и обсуждений, конверсия PR, размер коммитов, звёзды; `topic` подтягивается через явный broadcast join с `dim_repo` (`/*+ BROADCAST(dr) */`) |
| `topic_mart` | `topic × event_date` | `total_events`, `topic_share`, `top_repo`, `distinct_repos`, `distinct_actors`, `commits_sum` | конкуренция тем: доля темы в дне, лидер темы, широта и объём |
| `actor_mart` | `actor_login × topic` | `total_events`, `push_events`, `pr_events`, `issue_events`, `rank_in_topic` | вклад и концентрация авторов (оконная `RANK()` внутри темы) |
| `pr_mart` | `repo_name × pr_number` | `topic`, `opened_at`, `merged_at`, `merged`, `merge_days` | жизненный цикл PR: когда открыт/смержен, сколько дней жил (`datediff(merged_at, opened_at)`); `opened_at = COALESCE(min(pr_created_at), min(created_at события opened))` |

![Gold-витрины](docs/schemes/02_gold_marts.png)

### Метрики и меры

4 KPI (верхний уровень, `reports/baseline_kpi.json`):

| KPI | Формула | Смысл |
|---|---|---|
| Development Pulse | `sum(payload_size WHERE PushEvent) / count(distinct event_date)` | коммитов в день — реальный объём разработки |
| Community Engagement | доля событий `PullRequestEvent`, `IssuesEvent`, `IssueCommentEvent`, `PullRequestReviewEvent` | насколько сообщество обсуждает и сопровождает код, а не только пушит |
| Contributor Breadth | `count(distinct actor_login) / (count(*) / 1000)` | сколько разных авторов приходится на 1000 событий — широта сообщества |
| Topic Momentum | `(events_dayN − events_dayN−1) / events_dayN−1` по темам | дневной импульс темы (DoD — окно короче двух недель) |

9 signature-метрик (`reports/metrics_dictionary.json` — формула, единица, источник, оговорка):
`noise_ratio` (доля push), `discussion_ratio` (доля обсуждений), `pr_merge_rate` (смерженные/открытые PR),
`pr_merge_velocity` (медиана `merge_days`), `commit_size` (средний `payload_size`), `star_velocity`
(звёзд/день), `fork_to_pr_conversion` (открытые PR/форки), `activity_concentration_top10` (доля топ-10
акторов), `release_cadence` (релизов/месяц). Деления защищены от нуля; для метрик, зависящих от
`pr_merged` из payload, есть оговорка о мерж-ботах, закрывающих PR без флага.

## Как запустить и получить результат

### Подготовка

```
uv sync
```

### 1. Конфиг

Всё настраивается в [configs/pipeline_config.json](configs/pipeline_config.json): `source.base_url`
(источник GH Archive), `source.window` (даты), `source.hours` (`null` — все 24 часа),
`topics_mapping` (какие репозитории и к какой теме относятся), `paths` (куда писать),
`partition_by` (`event_month`), `quality_thresholds`, `allowed_event_types`.

### 2. Скачать RAW

```
uv run python -m src.extract --help
uv run python -m src.extract --config pipeline_config
```

Можно ограничить запуск: `--repos owner/repo ...`, `--topics ml diffusion`, `--start 2025-06-03 --end 2025-06-03`,
`--hours 10 11`, `--base-url <зеркало>`, `--raw-dir <каталог>`, `--timeout`, `--retries`.
Повторный запуск по тем же файлам — NOOP: они сверяются по SHA-256 из манифеста, сеть не используется.
Результат: `data/raw/YYYY-MM-DD/H.json.gz`, `data/raw/raw_manifest.json`; при указании `--repos`/`--topics`
дополнительно пишутся подвыборки `data/raw/targets/<slug>/…`.

### 3. Прогнать конвейер

```
uv run python -m src.main --full
```

или по стадиям: `uv run python -m src.main --stage transform|quality|silver|gold|reconcile|metrics|charts|report`
(есть имитация сбоя: `--stage transform --simulate-failure <имя файла>`). Стадии идемпотентны:
transform пропускает уже обработанные файлы (checkpoint), silver не перезаписывает неизменившиеся месяцы.

После `--full` результат лежит здесь:

| Что | Где |
|---|---|
| очищенные данные | `data/clean/` (Parquet), `data/rejected/` (JSONL) |
| Silver | `data/silver/event_month=YYYY-MM/` |
| DWH (звезда) | `data/gold/dwh/fact_events`, `dim_event_type`, `dim_repo`, `dim_actor`, `dim_date`, `dim_topic` |
| витрины | `data/gold/daily_mart`, `repo_mart`, `topic_mart`, `actor_mart`, `pr_mart` |
| качество и сверки | `reports/quality_log.json`, `reports/alerts.json`, `reports/final_report.json` |
| KPI и словарь метрик | `reports/baseline_kpi.json`, `reports/metrics_dictionary.json`, `reports/skew_by_type.json` (замер перекоса по `type`) |
| графики | `reports/charts/heatmap.png`, `pareto.png`, `slope.png`, `funnel.png` |
| BI-отчёт | `reports/bi_report.html` (+ `dashboard_spec.json`, `business_insights.json`, `report_config.json`) |
| журнал прогона | `reports/task_log.jsonl`, `run_summary.json`, `timings.csv` |

`reports/bi_report.html` автономный: стили внутри, PNG встроены в base64, внешних подключений (CDN,
скриптов) нет; внешние ссылки — только GitHub в таблице репозиториев, рядом относительные ссылки на
отчёты по репозиториям.
открывается локально без сети. Срез отчёта задаётся в `reports/report_config.json` (`period`, `topic`, `repo`).

### 4. Отчёт по одному репозиторию

```
uv run python -m src.repo_report owner/repo
```

Результат — `reports/repos/<owner__repo>/report.html` (автономный HTML, у каждого графика пояснение
с числами) и 9 PNG 16×9″: активность по категориям, звёзды и релизы, PR-поток и хвост PR, время жизни PR
до merge, SLA первого ответа на issues, ревью PR, состав сообщества (роли и концентрация), heatmap
«день недели × час», аномалии дневной активности.

### 5. Полный цикл по репозиторию и окну дат

```
uv run python -m src.run_repo owner/repo --start 2025-01-01 --end 2025-01-31
```

Одна команда: докачивает недостающие RAW-файлы окна, прогоняет все 9 стадий DAG для среза этого
репозитория и собирает оба отчёта. Также принимает ссылку `https://github.com/owner/repo(.git)` и
`--base-url`; без `--start/--end` берётся окно из конфига. RAW общий (`data/raw`), результаты
изолированы: `data/runs/<owner__repo>/{clean,rejected,silver,gold,state}` и
`reports/runs/<owner__repo>/` (`bi_report.html`, `charts/`, `repo_report/report.html` + 9 PNG и все
JSON-артефакты стадий). Тема репозитория берётся из `topics_mapping`, иначе `other`; для среза одного
репозитория порог `max_rejected_ratio` ослаблен до 0.5.

![Цикл по одному репозиторию](docs/schemes/04_repo_flow.png)

### 6. Тесты

```
uv run pytest -q
uv run ruff check src tests
```

Сетевые тесты (реальный часовой файл) включаются отдельно: `RUN_NETWORK_TESTS=1 uv run pytest -q -s -m network`.

## Отчёты и схемы

- `reports/bi_report.html` — сводный BI-отчёт по окну: KPI-карточки, таблицы «Темы» и
  «Репозитории анализа» (все репозитории среза; название ведёт на отчёт по репозиторию
  `reports/repos/<owner__repo>/report.html`, рядом ссылка на GitHub), инсайты, 4 встроенных PNG.
- `reports/repos/<owner__repo>/report.html` — отчёт по одному репозиторию (9 графиков с пояснениями).
- `reports/runs/<owner__repo>/` — то же для изолированного прогона через `run_repo`.
- Метрики, словарь и устройство дашборда: [reports/metrics_dictionary.json](reports/metrics_dictionary.json),
  [reports/dashboard_spec.json](reports/dashboard_spec.json), [reports/business_insights.json](reports/business_insights.json).
- Все схемы-иллюстрации (16:9): `docs/schemes/01_star_dwh.png` … `06_overview.png`, пояснения —
  [docs/schemes/README.md](docs/schemes/README.md); промпты для их перерисовки —
  [docs/SCHEMA_PROMPT.md](docs/SCHEMA_PROMPT.md).

![Карта отчётов](docs/schemes/05_reports_map.png)

## Структура проекта

| Путь | Что там |
|---|---|
| [configs/pipeline_config.json](configs/pipeline_config.json) | единый конфиг: источник, окно, репозитории/темы, пути, пороги, допустимые типы |
| [src/extract.py](src/extract.py) | скачивание RAW, манифест, SHA-256, NOOP; CLI `python -m src.extract` |
| [src/transform.py](src/transform.py) | RAW → CLEAN (Parquet) / REJECTED (JSONL), checkpoint |
| [src/quality.py](src/quality.py) | Data Quality Gate: 6 проверок, журнал качества `quality_log.json`, `alerts.json` |
| [src/silver.py](src/silver.py) | Silver: дедуп по `id`, партиции `event_month` |
| [src/dwh.py](src/dwh.py) | DWH: `fact_events` + 5 измерений |
| [src/marts.py](src/marts.py) | 5 Gold-витрин на Spark SQL (temp view `silver` + broadcast join `dim_repo` в `repo_mart`) |
| [src/reconcile.py](src/reconcile.py) | 3 сверки → `final_report.json` |
| [src/metrics.py](src/metrics.py) | 4 KPI + 9 signature-метрик + замер перекоса по `type` → `baseline_kpi.json`, `metrics_dictionary.json`, `skew_by_type.json` |
| [src/charts.py](src/charts.py) | 4 графика → `reports/charts/*.png` |
| [src/report.py](src/report.py) | `bi_report.html`, `dashboard_spec.json`, `business_insights.json` |
| [src/repo_report.py](src/repo_report.py) | отчёт по одному репозиторию (9 PNG + HTML), CLI `python -m src.repo_report` |
| [src/run_repo.py](src/run_repo.py) | полный цикл по репозиторию и окну дат, CLI `python -m src.run_repo` |
| [src/orchestrator.py](src/orchestrator.py) | DAG стадий, `task_log.jsonl`, `run_summary.json`, `timings.csv`, `alerts.json` |
| [src/main.py](src/main.py) | CLI конвейера: `python -m src.main --full` / `--stage <имя>` |
| [src/spark_session.py](src/spark_session.py), [src/checkpoint.py](src/checkpoint.py), [src/config.py](src/config.py) | локальный SparkSession (Java 17+, Hadoop), checkpoint, загрузка конфига |
| [tests/](tests/) | pytest по всем стадиям: extract (локальный HTTP-сервер), transform, quality, silver, dwh, marts, reconcile, metrics, charts, report, orchestrator, repo_report, run_repo |
| `data/` | `raw/`, `clean/`, `rejected/`, `silver/`, `gold/`, `runs/`, `state/` — данные и результаты стадий (не в git) |
| `reports/` | артефакты основного прогона, `reports/repos/<owner__repo>/`, `reports/runs/<owner__repo>/` |
| [docs/](docs/) | [спецификация](docs/spec_gh_archive_etl_bi.md), [план](docs/plan.md), [PROJECT_BRIEF](docs/PROJECT_BRIEF.md), [ARCHITECTURE](docs/ARCHITECTURE.md), [DATA_DICTIONARY](docs/DATA_DICTIONARY.md), [DATA_CONTRACT.json](docs/DATA_CONTRACT.json), [ACCEPTANCE_CRITERIA](docs/ACCEPTANCE_CRITERIA.md), [DEFENSE_PLAN](docs/DEFENSE_PLAN.md), [SCHEMA_PROMPT](docs/SCHEMA_PROMPT.md), [schemes/](docs/schemes/README.md) |

## Ограничения и особенности

- Работает локально в Spark (`local[*]`), без кластеров и облачных сервисов. На Windows с Python 3.14
  Python-воркеры pyspark падают, поэтому все операции — JVM-операции Spark (DataFrame API, Spark SQL),
  без `createDataFrame`/RDD/UDF; тестовые фикстуры — jsonl-файлы + `spark.read.schema`.
- Spark 4 требует Java 17+; `get_spark()` сам подставляет установленный JDK 17, если `JAVA_HOME` старее,
  и добавляет `%HADOOP_HOME%\bin` в `PATH` (без этого на Windows падает запись Parquet).
- Источник `data.gharchive.org` периодически троттлит соединения, отдельные часы могут быть недоступны —
  окно и состав файлов задаются конфигом, недостающие файлы transform подхватит как pending.
- Пороги качества, список допустимых типов событий, темы и репозитории вынесены в конфиг; при FAIL Data Quality Gate
  конвейер останавливается до сборки отчёта.
