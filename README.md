# Итоговая работа блока 10 — ETL и BI по GH Archive

Воспроизводимый ETL/BI-пайплайн по событиям GitHub (`RAW → CLEAN/REJECTED → Quality Gate →
Silver Parquet → DWH → 5 Gold-витрин → сверки → KPI → PNG → HTML → final_report.json`),
отчёт по одному репозиторию (9 графиков) и единый запуск полного цикла по репозиторию и окну дат.

- `docs/spec_gh_archive_etl_bi.md` — входная спецификация (как есть).
- `docs/plan.md` — план работ, журнал решений D1–D28 и факты обновлений (раздел 10).
- Реализованы все стадии DAG: Extract (скачивание, манифест, NOOP) → Transform (CLEAN/REJECTED) →
  Quality Gate (6 правил) → Silver (23 колонки, партиции `event_month`) → DWH (`fact_events` + 5 `dim_*`) →
  Gold (5 витрин) → Reconcile (3 сверки) → Metrics (4 KPI + signature) → Charts (4 PNG) →
  Report (`bi_report.html`) + оркестратор; плюс RepoReport (9 PNG) и `src.run_repo` (весь цикл по одному репо).

## Текущее состояние (факт, 19.12.2026)

- Основной прогон: окно 2025-01-01…2025-02-04 (35 суток, обработано 831 из 840 часовых файлов RAW, 74 ГБ),
  26 репозиториев, 4 темы; CLEAN/Silver/fact_events — **150 007 строк, 23 колонки**; REJECTED 110 (все
  `unknown_event_type`); Quality Gate **PASS** (WARN `payload_size_sane` 0,004911 при пороге 0,001);
  Reconcile 3/3 passed (count 150 007; commits_sum 913 397; 26 репо, дублей id 0).
- DWH: `fact_events` 150 007, `dim_event_type` 13, `dim_repo` 26, `dim_actor` 34 680 (24 бота), `dim_date` 831,
  `dim_topic` 4. Gold-витрины: `daily_mart` 140, `repo_mart` 799, `topic_mart` 140, `actor_mart` 36 225,
  **`pr_mart` 7 199** (merged 2 162, `merge_days` заполнен у 2 162; `opened_at` = COALESCE(`pr_created_at`,
  событие opened)).
- KPI (baseline): Development Pulse 26 097,0571; Community Engagement 0,400488; Contributor Breadth 231,1825;
  Topic Momentum DoD (последний день неполный): cnn +5,35 %, diffusion −37,46 %, ml −35,91 %,
  transformers −32,13 %; signature: noise 0,147946, discussion 0,327911, merge rate 0,413269, merge velocity
  1 дн., commit size 41,157, star velocity 840,69/день, fork→PR 1,330478, top-10 0,359563, релизы 27 / 1.
- `python -m src.main --full`: `status ok`, 9 задач, **47,5 с** по задачам (замер 19.12.2026: 21:45:42 →
  21:46:37); timings: quality 8,46 / silver 7,16 / gold 17,57 / reconcile 3,13 / metrics 3,33 / charts 3,12 /
  report 1,77 с (extract и transform NOOP). Повторный запуск — те же числа.
- Дополнительно: `python -m src.repo_report <owner>/<repo>` → `reports/repos/<owner__repo>/report.html` + 9 PNG;
  19.12.2026 сгенерированы отчёты **по всем 26 репозиториям** (43 МБ, окно 2025-01-01…2025-02-04, базовый
  Silver 150 007; `pytorch/pytorch` — 1,17 МБ, 60 780 событий; `ollama/ollama` — 0,99 МБ, 18 337 событий). Полный цикл по
  репозиторию: `uv run python -m src.run_repo pytorch/pytorch --start 2025-01-01 --end 2025-02-04` →
  `reports/runs/pytorch__pytorch/` (62 331 событие, `bi_report.html` + `repo_report/report.html` + 9 PNG;
  840 файлов RAW, в т.ч. докачанные 9 часов 2025-02-04 h15–23, transform 4 513 с).
  Подробности — в разделах ниже.
- Тесты: **70 passed, 2 skipped** (~2,5 мин); `ruff format`/`ruff check` — чисто.
- Обновление 19.12.2026: докачаны 9 часов 2025-02-04 h15–23 (1,13 ГБ) и прогнан полный цикл `src.run_repo
  pytorch/pytorch --start 2025-01-01 --end 2025-02-04` на 840 файлах: `status ok`, 9 задач, 62 331 событие,
  REJECTED 93, Quality PASS (WARN `payload_size_sane`), `dim_event_type` 13, `dim_repo` 1, `dim_actor` 2 484,
  `dim_date` 838, `dim_topic` 1, `daily/repo/topic_mart` 35/35/35, `actor_mart` 2 483, `pr_mart` 2 238,
  Reconcile 3/3; KPI: Pulse 21 853,6571, Engagement 0,385282, Breadth 39,8357, momentum ml 0,475116; отчёты —
  `reports/runs/pytorch__pytorch/bi_report.html` (4 PNG) и `repo_report/report.html` (9 PNG). Базовый срез
  и документация/схемы остаются на 831 файле (150 007): 9 докачанных часов в базовый прогон не включены и
  удалены из `data/raw` (иначе следующий `src.main --full` изменил бы все числа; при повторном `run_repo`
  они докачиваются сами). После отката `src.main --full` по всем 26 репозиториям: `status ok`, 150 007.
  Исправлено по ходу: `src/spark_session.py` добавляет `%HADOOP_HOME%\bin` в `PATH` (без этого запись
  Parquet на Windows падает `UnsatisfiedLinkError NativeIO$Windows.access0`); `src/quality.py` не падает
  на пустых суммах при отсутствии PushEvent; `src/run_repo.py` всегда перезаписывает `report_config.json`
  (иначе после смены окна в BI-отчёте оставался старый период), не запускает RepoReport при неуспешном DAG
  и возвращает код 1.
- Документы: `docs/ARCHITECTURE.md`, `docs/PROJECT_BRIEF.md`, `docs/DATA_DICTIONARY.md` (23 колонки, 7 199),
  `docs/DATA_CONTRACT.json`, `docs/ACCEPTANCE_CRITERIA.md` (7 критериев), `docs/DEFENSE_PLAN.md`,
  `docs/SCHEMA_PROMPT.md` (промпты для генерации схем-изображений: Nano Banana Pro / Gemini 3 Pro Image —
  6 листов 16:9: звезда DWH, Gold-витрины, пайплайн, цикл по репозиторию, карта отчётов, обзор; сохранять в
  `docs/schemes/`),
  `docs/plan.md` (D1–D28), `reports/project_readiness.json`.

## Схемы-иллюстрации

Готовые листы (16:9, сгенерированы по промптам `docs/SCHEMA_PROMPT.md`, лежат в `docs/schemes/`; числа на
них — базовый прогон: 831 файл, 150 007 событий, 26 репозиториев, 4 темы):

![Обзор проекта](docs/schemes/06_overview.png)
*06_overview — обзор проекта одним слайдом.*

![Звезда DWH](docs/schemes/01_star_dwh.png)
*01_star_dwh — `fact_events` (23 поля) + 5 измерений DWH.*

![Gold-витрины](docs/schemes/02_gold_marts.png)
*02_gold_marts — 5 Gold-витрин: ключи, строки, поля.*

![Пайплайн](docs/schemes/03_pipeline.png)
*03_pipeline — слои RAW → … → `bi_report.html`, оркестратор (9 задач).*

![Цикл по одному репозиторию](docs/schemes/04_repo_flow.png)
*04_repo_flow — `src.run_repo`: докачка RAW → DAG → `RepoReport`; внизу — факты демо-прогона pytorch за 1–2.01.2025.*

![Карта отчётов](docs/schemes/05_reports_map.png)
*05_reports_map — BI-отчёт (`bi_report.html`, 4 PNG) и отчёт по репозиторию (9 PNG).*

Пояснения к листам — `docs/schemes/README.md`. Демо-числа `run_repo` на листах 04/05 (48 файлов, 2 021 событие)
относятся к первому демо-прогону за 1–2.01.2025; текущий `reports/runs/pytorch__pytorch/` содержит полный
прогон за 2025-01-01…2025-02-04 (62 331 событие).

## Подготовка

```
uv sync
```

## Тесты

```
uv run pytest -q                          # полный прогон (70 passed, 2 skipped)
uv run pytest -q -s                       # то же + печать замеров времени
uv run pytest -q tests/test_config.py     # только конфиги
```

Сетевые тесты (реальный источник, 1 часовой файл) включаются переменной `RUN_NETWORK_TESTS=1`:

```
# bash
RUN_NETWORK_TESTS=1 uv run pytest -q -s -m network
# PowerShell
$env:RUN_NETWORK_TESTS="1"; uv run pytest -q -s -m network
```

## Конфиги

Единый конфиг пайплайна — `configs/pipeline_config.json` (имя конфига в CLI — без расширения).

- `source.base_url` — `https://data.gharchive.org/` (оригинал; зеркало HF содержит только
  2025-06-01…07), `source.window` — 2025-01-01…2025-02-04, `source.hours` — `null` (все 24 часа);
- `topics_mapping` — 26 репозиториев, 4 темы (`ml`, `transformers`, `cnn`, `diffusion`):
  14 из спецификации + 12 активных (pytorch/pytorch, tensorflow/tensorflow, scikit-learn,
  keras, mlflow / vllm, ollama, peft / ultralytics, opencv / ComfyUI, CompVis/stable-diffusion);
- `paths` (`raw`, `clean`, `rejected`, `silver`, `gold`, `reports`, `state`),
  `partition_by` = `event_month`, `quality_thresholds`, `allowed_event_types` (14 типов),
  `sparse_threshold` = 50.

## Запуск скачивания (CLI)

```
uv run python -m src.extract --help
```

```
uv run python -m src.extract --config pipeline_config --topics diffusion \
    --hours 10 --start 2025-06-03 --end 2025-06-03
```

Параметры:

| Флаг | Смысл |
|---|---|
| `--config` / `-c` | имя конфига из `configs/` (по умолчанию `pipeline_config`) |
| `--repos` | ограничить набор репозиториями `owner/name` (через пробел) |
| `--topics` | ограничить набор темами (`ml`, `transformers`, `cnn`, `diffusion`) |
| `--start`, `--end` | даты YYYY-MM-DD; переопределяют `source.window` |
| `--hours` | часы UTC 0..23 через пробел; переопределяют `source.hours` |
| `--raw-dir` | корень RAW (по умолчанию `data/raw`) |
| `--base-url` | переопределить источник |
| `--config-dir` | каталог конфигов (по умолчанию `configs/`) |
| `--timeout`, `--retries` | таймаут сокета (с) и число попыток на файл |

Результат: `data/raw/YYYY-MM-DD/H.json.gz` (исходные часовые файлы),
`data/raw/targets/<slug>/YYYY-MM-DD/H.events.jsonl.gz` (подвыборки по репозиториям) и
`data/raw/raw_manifest.json` (url, bytes, sha256, rows_total, rows_matched по таргетам).
Повторный запуск по тем же данным — NOOP: HTTP-запросов нет, используется sha256 из манифеста.
404/410 → ошибка `SourceError` сразу, 5xx/сеть — ретраи с backoff.

## Тестовый прогон на полном объёме: 2025-01-01…2025-02-04

Окно 2025-01-01…2025-02-04 — это 35 суток × 24 ч = **840 часовых файлов** (~80 ГБ).

1. Проверка на уже скачанном `data/raw` (идемпотентность: 831 файл → NOOP, докачиваются
   9 недостающих часов 2025-02-04 h15–23):

```
uv run python -m src.extract --config pipeline_config --repos roboticcam/machine-learning-notes --start 2025-01-01 --end 2025-02-04
```

Ожидаемо: 831 файл — NOOP без HTTP (сверка sha из манифеста), 9 файлов (~0,7 ГБ, ~3–5 мин)
скачиваются и разбираются.

2. Чистый повтор «такого же объёма» в отдельный каталог (не трогая `data/raw`):

```
uv run python -m src.extract --config repositories_gharchive --repos roboticcam/machine-learning-notes --start 2025-01-01 --end 2025-02-04 --raw-dir D:/study/etl/raw_test
```

Ожидаемо: 840 файлов, ~80 ГБ; время ≈ 4 ч на скачивание (≈4,7 МБ/с) + ≈2 ч на скан
таргета (≈8,8 с/файл) ≈ 6–7 ч. На `D:` свободно ~108 ГБ — влезет, но после теста каталог
лучше удалить; вариант на `C:` (≈508 ГБ свободно):
`--raw-dir C:/Users/Ivan/AppData/Local/hermes/cache/scratch/raw_test`.

Пояснения:

- `--config pipeline_config` — `base_url` = `https://data.gharchive.org/` (оригинал) из конфига;
- `--start`/`--end` переопределяют окно из конфига (в конфиге уже 2025-01-01…2025-02-04);
- `--hours` не указываем — `source.hours = null` → все 24 часа;
- `--repos` обязателен для теста: без него команда возьмёт все 14 репозиториев и будет
  сканировать каждый файл 14 раз (≈ +28 ч);
- для фонового запуска с логом добавь `> download_test.log 2>&1 &` (bash) либо запусти
  через terminal с `background=true`.

## Запуск из кода

```python
from src.extract import download_from_config

res = download_from_config(
    "repositories",           # имя конфига из configs/
    topics=["diffusion"],     # или repos=["huggingface/diffusers"]
    hours=(10,),              # если не задать — из config / все 24
    start_date="2025-06-03",
    end_date="2025-06-03",
)
res["huggingface/diffusers"].rows_matched  # число совпавших событий
```

## Структура

```
configs/            pipeline_config.json — единый конфиг пайплайна
docs/               спецификация, план (D1–D28), PROJECT_BRIEF, ARCHITECTURE, DATA_DICTIONARY (таблицы, поля,
                    схема БД),                    SCHEMA_PROMPT (промпты для рисования схем-изображений: Nano Banana Pro и аналоги),
                    schemes/ (сюда сохраняются готовые схемы-картинки 01…06),
                    DATA_CONTRACT.json, ACCEPTANCE_CRITERIA, DEFENSE_PLAN
src/config.py       загрузка конфига по имени (ConfigError, load_config, load_repositories)
src/extract.py      GHArchiveDownloader, download_from_config, CLI (python -m src.extract)
src/spark_session.py локальный SparkSession (local[12], HADOOP_HOME, Java 17+ — сам подставляет установленный JDK 17, если JAVA_HOME указывает на старую Java)
src/checkpoint.py   state/checkpoint.json: load/save/pending/mark_failed
src/transform.py    Transformer: RAW → CLEAN (Parquet) / REJECTED (JSONL), §4.2
src/quality.py      QualityGate: 6 правил §4.3 → quality_log.json, alerts.json
src/silver.py       Silver Parquet §4.4: дедуп по id, dynamic overwrite партиций event_month
src/dwh.py          DWH §6: fact_events + dim_event_type/repo/actor/date/topic (data/gold/dwh)
src/marts.py        Gold-витрины §4.5 (Spark SQL по temp view silver): daily/repo/topic/actor/pr_mart
src/reconcile.py    сверки §10 → reports/final_report.json
src/metrics.py      4 KPI §8.1 + signature §8.2 → baseline_kpi.json, metrics_dictionary.json
src/charts.py       4 PNG (heatmap, pareto, slope, funnel) → reports/charts/
src/report.py       bi_report.html (автономный), dashboard_spec, business_insights, report_config
src/repo_report.py  отчёт по одному репозиторию: 9 крупных PNG + HTML с пояснениями (python -m src.repo_report owner/repo)
src/run_repo.py     полный цикл по одному репозиторию и окну дат (python -m src.run_repo owner/repo --start --end)
src/orchestrator.py DAG всех стадий: task_log.jsonl, run_summary.json, timings.csv, alerts
src/main.py         CLI: python -m src.main --stage <имя> | --full
tests/              pytest (14 файлов, 70 passed / 2 skipped): extract (локальный HTTP-сервер), конфиг,
                    transform, quality, silver, marts, reconcile, metrics, report, orchestrator,
                    repo_report, run_repo
data/raw/           сырые часовые файлы и манифест (не в git)
data/clean, data/rejected, data/silver, data/gold, state/, data/runs/ — результаты стадий (не в git)
reports/            артефакты основного прогона, reports/repos/<owner__repo>/ (RepoReport),
                    reports/runs/<owner__repo>/ (run_repo)
```

## Transform и Quality Gate

```
uv run python -m src.main --stage transform
uv run python -m src.main --stage quality
uv run python -m src.main --stage transform --simulate-failure 2025-01-15-3.json.gz
```

- `transform` читает ещё не обработанные raw-файлы окна (по `state/checkpoint.json` и sha256
  из `raw_manifest.json`), пишет `data/clean/` (Parquet, 13 файлов, 23 колонки, кластеризовано по `event_date`) и
  `data/rejected/` (JSONL с `reject_reason`: `parse_error`, `missing_required_field:<field>`,
  `invalid_timestamp`, `unknown_event_type`); повторный запуск — NOOP, `--simulate-failure`
  помечает файл `failed` для переобработки.
- `quality` считает 6 правил (`rejected_ratio`, `duplicate_ids`, `null_ratio_required`,
  `payload_size_sane`, `clean_not_empty`, `time_window`) → `reports/quality_log.json` и
  `reports/alerts.json`; статус `FAIL` (при `rejected_ratio` > 5 % или пустом CLEAN).
- `silver` дедуплицирует CLEAN по `id` (`row_number() over (partition by id order by created_at)` = 1),
  пишет `data/silver` Parquet с `partitionBy("event_month")` в режиме dynamic overwrite
  (перезаписываются только месяцы из нового набора; без изменений — NOOP `status: noop`).
- `gold` строит DWH (`data/gold/dwh/`: `fact_events` + `dim_event_type` (push/pr/issue/watch/fork/
  release/other), `dim_repo`, `dim_actor` (+ `is_bot`), `dim_date` (event_date, hour, day_of_week,
  month), `dim_topic`) и 5 витрин в `data/gold/<имя>/`: `daily_mart`, `repo_mart`, `topic_mart`,
  `actor_mart`, `pr_mart` (Spark SQL, temp view `silver`). `pr_mart`: `opened_at = COALESCE(min(pr_created_at),
  min(created_at события opened))`, `merge_days = datediff(merged_at, opened_at)`; 7 199 строк, merged 2 162.
- `reconcile` считает 3 сверки §10 (count CLEAN=Silver=витрины; сумма `payload_size` PushEvent =
  `commits_sum`; distinct repo + отсутствие дублей id) → `reports/final_report.json`
  (`check`, `expected`, `actual`, `status`).
- `metrics` считает 4 KPI §8.1 и 9 signature-метрик §8.2 (деления защищены от нуля) →
  `reports/baseline_kpi.json`, `reports/metrics_dictionary.json` (13 метрик: формула, единица,
  источник, оговорка).
- `charts` строит 4 PNG в `reports/charts/`: heatmap «день недели × час», Pareto топ-20 акторов,
  slope долей тем по дням, воронка Watch → Fork → PR opened → PR merged (matplotlib, Agg).
- `report` собирает `reports/bi_report.html`: KPI-карточки, таблицы «Темы» и «Топ-10 репозиториев»,
  insights, 4 PNG встроены base64 (отчёт открывается локально без сети); фильтры `topic`/`repo`
  задаются в `reports/report_config.json` (создаётся при первом запуске); пишет `dashboard_spec.json`,
  `business_insights.json`.
- `python -m src.main --full` — весь DAG: extract → transform → quality → silver → gold → reconcile →
  metrics → charts → report; `reports/task_log.jsonl`, `run_summary.json`, `timings.csv`, `alerts.json`;
  при `Quality = FAIL` остальные задачи `skipped`, `bi_report.html` не создаётся, статус `quality_failed`.

## Прогон по окну 2025-01-01…2025-02-04 (факт)

- `transform` по 831 файлу (74 ГБ HDD): **89 мин**, результат
  `{'files': 831, 'rows_clean': 150007, 'rows_rejected': 110, 'status': 'done'}`;
  `data/clean` 4,6 МБ (Parquet, snappy), `data/rejected` 30 КБ (JSONL).
- Из 110 отказов все — `unknown_event_type` (в основном `CommitCommentEvent`,
  93 из 110 — pytorch/pytorch): типов в данных больше, чем 14 из `allowed_event_types`.
- `quality`: `{'status': 'PASS', 'clean': 150007, 'rejected': 110}`; 5 правил PASS,
  `payload_size_sane` — **WARN** (нет отрицательных, но доля `payload.size > 1000`
  равна 0,0049 при пороге 0,001 → в `reports/alerts.json`); `time_window` PASS
  (2025-01-01 00:38 … 2025-02-04 14:59).
- По темам CLEAN: ml 85 357, transformers 43 241, diffusion 10 912, cnn 10 497 (сумма 150 007).
- 9 часов 2025-02-04 h15–23 остались вне прогона (data.gharchive.org троттлит ~1 КБ/с);
  `transform` подхватит их как pending, когда файлы появятся в `raw_manifest.json`.
- Уроки: (1) `df.persist()` без предварительного действия в Spark 4 не экономит проход —
  план записи перечитывает raw, поэтому после `persist()` в `Transformer.run` стоит `df.count()`
  (прогрев кеша); (2) `repartition(N, "event_date")` вместо `partitionBy` — партиционированная
  запись с 831 задачей плодит десятки тысяч мелофайлов и вязнет на winutils; (3) HDD D: даёт
  ~28 МБ/с последовательно и ~10 МБ/с при 12 параллельных gz-задачах — отсюда 89 мин.

## Этап 3: Silver, DWH, Gold-витрины и сверки (факт 17.12.2026)

- `silver`: CLEAN 150 007 → Silver 150 007 (дублей id 0), партиции `event_month=2025-01`, `event_month=2025-02`;
  повторный запуск — NOOP (`{'rows': 0, 'partitions': 0, 'status': 'noop'}`), 19 с.
- `gold` (30 с): `fact_events` 150 007; `dim_event_type` 13 типов; `dim_repo` 26; `dim_actor` 34 680;
  `dim_date` 831 (пар date×hour); `dim_topic` 4; витрины: `daily_mart` 140, `repo_mart` 799,
  `topic_mart` 140, `actor_mart` 36 225, `pr_mart` 6 870 (после расширения Silver 18.12 — 7 199, см. ниже).
- `reconcile` (18 с): PASS, 3/3 — count 150 007 (CLEAN/Silver/daily_mart/topic_mart);
  commits_sum 913 397 (PushEvent payload_size = daily_mart = topic_mart); 26 репо = dim_repo, дублей id 0.
- Определения: `push_events` = PushEvent; `pr_events` = PullRequestEvent + PullRequestReview(Comment)Event;
  `issue_events` = IssuesEvent + IssueCommentEvent; `discussion_ratio` = (IssuesEvent + IssueCommentEvent +
  PullRequestReviewEvent)/все; `pr_opened` = PullRequestEvent action=opened; `pr_merged` = PullRequestEvent
  action=closed & pr_merged; `merge_rate` = pr_merged/pr_opened (null при 0 открытых); `commits_sum` =
  sum(payload_size) PushEvent (0 если пусто).

## Этап 4: KPI, графики, HTML-отчёт, оркестратор и документы (факт 18.12.2026)

- `python -m src.main --full`: `{'status': 'ok', 'tasks': 9}`, 44 с (09:22:42Z → 09:23:26Z); timings
  (актуальный прогон 18.12 после расширения Silver): extract 0,03 / transform 0,01 (NOOP) / quality 9,91 /
  silver 5,82 / gold 17,07 / reconcile 2,76 / metrics 3,03 / charts 3,55 / report 1,81 с. Повторный запуск
  даёт те же числа.
- KPI (baseline, 35 дней, 150 007 событий): Development Pulse 26 097,0571 коммитов/день;
  Community Engagement 0,400488; Contributor Breadth 231,1825; Topic Momentum (DoD, последний день):
  cnn +5,35 %, diffusion −37,46 %, ml −35,91 %, transformers −32,13 % (2025-02-04 неполный — нет часов 15–23).
- Signature: noise 0,147946; discussion 0,327911; PR merge rate 0,413269; merge velocity 1 дн.;
  commit size 41,157; star velocity 840,69/день; fork→PR 1,330478; концентрация топ-10 0,359563;
  релизы 2025-01 — 27, 2025-02 — 1.
- Графики: reports/charts/heatmap.png (22 КБ), pareto.png (46 КБ), slope.png (79 КБ), funnel.png (15 КБ).
- Отчёт: reports/bi_report.html (220 КБ, 4 PNG внутри base64, без внешних ссылок); фильтр
  `reports/report_config.json` `{"topic": "diffusion"}` → 3 события вместо 150 007.
- Оркестратор: reports/task_log.jsonl (9 строк), run_summary.json (status ok), timings.csv,
  alerts.json (WARN `payload_size_sane`); FAIL-ветка: 10 rejected → quality FAIL → задачи после
  quality `skipped`, bi_report.html нет, статус `quality_failed`.
- Описание всех таблиц и полей (зачем каждая колонка) + схема-звезда/снежинка DWH: docs/DATA_DICTIONARY.md.
- Документы 10.11: docs/PROJECT_BRIEF.md, docs/ARCHITECTURE.md, docs/DATA_CONTRACT.json,
  docs/ACCEPTANCE_CRITERIA.md (5 критериев), docs/DEFENSE_PLAN.md, reports/project_readiness.json
  (status ready, 32 артефакта, missing 0).
- Зависимости: + matplotlib 3.11.2 (uv add matplotlib). Тесты: 70 passed, 2 skipped; ruff чисто.


## Репозиторный отчёт: генератор графиков по одному репозиторию (факт 18.12.2026)

### Расширение Silver (23 колонки)

- В CLEAN/Silver добавлены поля: `pr_created_at` (`payload.pull_request.created_at` — у PR/Review/ReviewComment),
  `issue_number`, `issue_created_at` (`payload.issue.number` / `payload.issue.created_at` у IssuesEvent и
  IssueCommentEvent), `review_state` (`payload.review.state` у PullRequestReviewEvent); `pr_number` теперь
  берётся и для PullRequestReviewEvent / PullRequestReviewCommentEvent (`payload.pull_request.number`).
- `pr_mart`: `opened_at = COALESCE(min(pr_created_at), min(created_at события opened))` — `merge_days` считается
  и для PR, открытых до окна; строк стало 7 199 (было 6 870). Схема также в docs/DATA_DICTIONARY.md и
  docs/DATA_CONTRACT.json (23 колонки).
- Полный перепрогон transform: 97 мин (12:44:54 → 14:22:22), 831 файл, 150 007 clean / 110 rejected;
  после него `--full` 44 с: quality PASS (WARN `payload_size_sane` 0,004911), silver 150 007, gold:
  fact 150 007, dim_actor 34 680, pr_mart 7 199, reconcile passed 3/3; KPI/signature не изменились.
- Уроки прогона: `SPARK_CORES=4` не ускорил чтение (4,6 задачи/мин против ~7–12 на 12 ядрах: суммарная
  пропускная способность HDD не растёт, а время на задачу почти не падает); `SPARK_CORES=4 time uv ...` в bash
  даёт `time: command not found` — `time` должно быть первым словом команды (или `date` до/после).

### Запуск

```
uv run python -m src.repo_report pytorch/pytorch
```

Результат: `reports/repos/<owner__repo>/report.html` (автономный: CSS inline, PNG внутри base64) и 9 PNG
размером 16×9″ (≈1614×926 px после обрезки полей): `01_activity`, `02_stars`, `03_pr_flow`, `04_pr_life`,
`05_issue_sla`, `06_review`, `07_community`, `08_heatmap`, `09_anomaly`. К каждому графику в HTML —
пояснение с числами этого репозитория.

| # | График | Что показывает и зачем |
|---|--------|------------------------|
| 01 | Активность по категориям (stacked area) | из чего состоит «активность»; серая полоса — служебные Create/Delete, чтобы не путать автоматику с разработкой |
| 02 | Звёзды и релизы | новые звёзды/день (столбцы) + накопленно (линия) + пунктир релизов с тегом: растёт ли аудитория ступенями |
| 03 | PR-поток | opened / closed (все) / closed & merged по дням + хвост PR, открытых в окне и ещё не закрытых; закрытия «старых» PR в хвост не входят |
| 04 | Время жизни PR до merge | гистограмма `datediff(merged_at, pull_request.created_at)` + n, медиана, p90 |
| 05 | Время до первого ответа на issue | гистограмма часов от создания issue до первого комментария (issues, открытые в окне) + медиана/p90 |
| 06 | Ревью PR | гистограмма часов до первого PullRequestReviewEvent (PR, созданные в окне) + исходы `review.state` |
| 07 | Сообщество | роли акторов (коммиттеры / участники PR / пишущие в issues / только аудитория) + Pareto топ-15 акторов |
| 08 | Тепловая карта | день недели × час UTC; в пояснении — пик, главный тип событий в пике, доля выходных |
| 09 | Аномалии | дневные итоги против скользящей медианы ± 3·MAD (окно 7 дней), подписи выбросов |

### Факт: pytorch/pytorch (35 дней, 60 780 событий)

- Категории: служебные 35%, push 19%, PR 17%, issues 26%, звёзды 2%, форки 1%.
- Звёзды: 1 223 (34,9/день), максимум 46 (2025-01-03); релиз v2.6.0 (29.01).
- PR: открыто 1 505, закрыто 1 659 (из них PR из окна — 1 069), merged по флагу payload — 39;
  хвост открытых PR из окна вырос с 7 до 436. Закрытий без флага merge — 1 620, чаще всего закрывали
  pytorchmergebot (1 112) и github-actions[bot] (224): merge-бот закрывает PR, не выставляя merged,
  поэтому «сырой» merge rate по флагу занижен (оговорка есть в пояснении к графику).
- merge_days: n = 39, медиана 1 дн., p90 4 дн.
- Issues: открыто 680, ответили 525 (77%); медиана до первого ответа 1,6 ч, p90 67,1 ч.
- Ревью: получили 1 188 PR; медиана 5,0 ч, p90 83,7 ч; исходы approved 1 740, commented 2 392,
  dismissed 25, changes_requested 148.
- Сообщество: 2 461 актор; коммиттеры 113, участники PR 401, пишут в issues 945, только аудитория
  1 430 (58%); доля событий от ботов 41%.
- Heatmap: пик — Сб 02:00 UTC (1 132 события), из них DeleteEvent 818: еженедельная авточистка веток,
  а не активность людей.
- Аномалии: медиана 1 885 событий/день; выбросы 05.01 (473), 25.01 (619), 26.01 (719); пик 2 819
  (09.01) — 1,5× медианы. День 2025-02-04 неполный (нет часов 15–23) — это оговорено в шапке отчёта.
- Второй прогон для проверки граничных случаев — ollama/ollama (по конфигу тема transformers): 18 337
  событий, 13 024 звезды (71%), ботов 0%, 14 716 акторов (92% — только аудитория), пик звёзд 1 294
  (28.01), аномалия 28.01 — 1 627 (4,6× медианы), 04.02 — 495 (неполный день).
- Тесты: tests/test_repo_report.py (2 теста: 9 графиков + автономный HTML с пояснениями; неизвестный
  репозиторий → понятная ошибка), всего 70 passed, 2 skipped (с учётом `tests/test_run_repo.py`); ruff чисто.


## Полный цикл по одному репозиторию: `src.run_repo`

Одна команда: задать репозиторий и (необязательно) окно дат — программа докачает недостающие
часовые файлы RAW, прогонит все стадии DAG и соберёт оба отчёта.

```
uv run python -m src.run_repo FelixTheCatW/CoinVision --start 2025-01-01 --end 2025-01-01
uv run python -m src.run_repo https://github.com/FelixTheCatW/CoinVision      # окно из pipeline_config
```

- `repo` — `owner/repo` или ссылка `https://github.com/owner/repo(.git)`; без `--start/--end`
  берётся `source.window` из `configs/pipeline_config.json`, можно задать одну границу.
- `--base-url` — переопределить источник RAW (например, зеркало HF на 2025-06-01..07);
  по умолчанию `source.base_url` из конфига (`https://data.gharchive.org/`).
- Тема берётся из `topics_mapping`, если репозиторий там есть, иначе `other` (DWH/отчёты работают).
- RAW общий (`data/raw`, манифест обновляется `download_missing_raw`: файл с совпавшим sha256 — NOOP,
  без сети); результаты прогона изолированы: `data/runs/<owner__repo>/{clean,rejected,silver,gold,state}`
  и `reports/runs/<owner__repo>/` (`quality_log.json`, `alerts.json`, `final_report.json`,
  `baseline_kpi.json`, `metrics_dictionary.json`, `task_log.jsonl`, `run_summary.json`, `timings.csv`,
  `bi_report.html`, `charts/*.png`, `report_config.json`, `business_insights.json`, `dashboard_spec.json`).
- Отчёт по репозиторию (9 крупных PNG + автономный HTML с пояснениями): `reports/runs/<owner__repo>/repo_report/report.html`.
- Для среза одного репозитория порог качества `max_rejected_ratio` ослаблен до 0.5 (малая выборка;
  в REJECTED попадают и глобальные строки raw), остальные правила те же.
- Скачивание новых дат идёт с `data.gharchive.org` (может тормозить — ранее ~1 КБ/с на соединение);
  даты, уже лежащие в `data/raw` (окно 2025-01-01…2025-02-04), сеть не трогают.
- Код: `src/run_repo.py` (`parse_repo`, `make_cfg`, `RepoRun`, CLI), `download_missing_raw` в `src/extract.py`,
  `repo_slug` в `src/config.py`; тесты `tests/test_run_repo.py`.


Факт демо-прогона (18.12.2026; позже эта папка перезаписана полным прогоном за 2025-01-01…2025-02-04 —
62 331 событие, см. сводку вверху): `uv run python -m src.run_repo pytorch/pytorch --start 2025-01-01 --end 2025-01-02`

- download: 48 файлов, downloaded 0, skipped 48 (RAW уже в `data/raw`, sha256 совпал, сеть не трогалась);
- transform 51,5 с: 48 файлов, 8 587 249 строк raw → 2 021 clean, 0 rejected; quality PASS; silver 2 021 (1 партиция);
  gold: fact 2 021, dim_event_type 10, dim_actor 214, pr_mart 113, daily/repo/topic_mart 2, actor_mart 214;
  reconcile passed 3/3; metrics: dev pulse 11 016,5, engagement 0,36665, breadth 105,8882, momentum ml +506,6%;
  report: bi_report.html (2 021 событие) + `reports/runs/pytorch__pytorch/repo_report/report.html` (9 PNG, окно 2025-01-01…2025-01-02).
- Повторный запуск: download skipped 48, transform noop, весь цикл ~31 с, отчёты пересобраны.
- Профиль FelixTheCatW: в окне 2025-01-01…2025-02-04 (831 файл RAW) и на HF-зеркале 2025-06-01…07 (168 файлов)
  событий с его логином/репозиториями 0 (проверено сканом всех файлов). В 2026 декабрьский поток GH Archive
  деградирован (~5 тыс. событий/час, нет PushEvent/CreateEvent/DeleteEvent): за 2026-12-01…16 у
  `FelixTheCatW/study-etl` в архиве 1 событие (PR 15.12), прогон заканчивается Quality FAIL по `rejected_ratio`
  (40 глобально битых ForkEvent без `repo.name`); полноценный архив 2026 — апрель–июнь (у
  `FelixTheCatW/ai-diploma-konys_yl88` 19 событий 12–29.04.2026, у `infomath-study` 14 событий 7.06–2.07.2026) —
  там `run_repo` отрабатывает полностью.
