# ARCHITECTURE — GH Archive ETL/BI

## Поток данных

```
data.gharchive.org                 src/extract.py (GHArchiveDownloader, download_from_config)
        │  HTTP GET, sha256, NOOP
        ▼
data/raw/YYYY-MM-DD/H.json.gz + raw_manifest.json
        │  src/transform.py (Transformer): parse JSON, scope=mapped, reject_expr
        ├──► data/rejected/ (JSONL: id, type, created_at, repo_name, actor_login, reject_reason, raw, _file)
        └──► data/clean/ (Parquet, 13 файлов, 23 колонки, кластеризовано по event_date)
                 │  src/quality.py (Data Quality Gate): 6 проверок → журнал качества quality_log.json, alerts.json
                 │  При FAIL — DAG останавливается (Report не собирается)
                 ▼
data/silver/event_month=YYYY-MM (Parquet, дедуп по id, dynamic overwrite)
                 │  src/dwh.py (Dwh): fact_events + dim_event_type/repo/actor/date/topic
                 │  src/marts.py (Marts): daily/repo/topic/actor/pr_mart (Spark SQL, broadcast dim_repo в repo_mart)
                 ▼
data/gold/{dwh,daily_mart,repo_mart,topic_mart,actor_mart,pr_mart}
                 │  src/reconcile.py (Reconcile): 3 проверки → reports/final_report.json
                 │  src/metrics.py (Metrics): 4 KPI + signature + skew_by_type → baseline_kpi.json, metrics_dictionary.json
                 │  src/charts.py (Charts): heatmap / pareto / slope / funnel → reports/charts/*.png
                 │  src/report.py (Report): bi_report.html (автономный), dashboard_spec, insights, report_config
                 ▼
reports/* (артефакты); оркестрация — src/orchestrator.py (task_log, run_summary, timings.csv, alerts)

Отчёты по одному репозиторию:
  src/repo_report.py (RepoReport): Silver → 9 PNG + автономный report.html → reports/repos/<owner__repo>/
  src/run_repo.py (RepoRun): repo + [--start --end] → download_missing_raw → DAG (9 стадий) → RepoReport
      → data/runs/<owner__repo>/{clean,rejected,silver,gold,state}, reports/runs/<owner__repo>/…
```

![Пайплайн данных](schemes/03_pipeline.png)

## Модули

| Модуль | Ответственность |
|---|---|
| `src/config.py` | загрузка `configs/<имя>.json`, валидация topics_mapping, `repo_slug` (`owner/repo` → `owner__repo`) |
| `src/extract.py` | скачивание часовых файлов, манифест (sha256/размер/строки), фильтрация по цели, `download_missing_raw` (докачка окна с перепроверкой манифеста, NOOP при совпавшем sha256), CLI |
| `src/spark_session.py` | локальный `SparkSession` (local[12], UI off, shuffle 24, HADOOP_HOME) |
| `src/checkpoint.py` | `state/checkpoint.json`: статусы файлов, pending, mark_failed |
| `src/transform.py` | Transform: очистка и приведение типов, базовые признаки (`event_date/hour/month`), разворот `payload`; RAW → CLEAN/REJECTED с причиной отклонения (23 колонки Silver), checkpoint по SHA-256, инкрементальная обработка и NOOP |
| `src/quality.py` | Data Quality Gate: 6 проверок (дубли ID, пропуски, диапазоны, окно дат, непустой CLEAN, доля отклонённых), журнал качества и алерты; FAIL останавливает конвейер до отчёта |
| `src/silver.py` | дедуп id, `partitionBy(event_month)`, dynamic overwrite, NOOP |
| `src/dwh.py` | fact_events + dim_* (категории типов, is_bot) |
| `src/marts.py` | 5 витрин §4.5 на Spark SQL (temp view `silver`, temp view `dim_repo`; в `repo_mart` явный broadcast join `/*+ BROADCAST(dr) */` с `dim_repo`) |
| `src/reconcile.py` | 3 сверки §10 → `final_report.json` |
| `src/metrics.py` | KPI §8.1, signature §8.2, словарь, baseline, замер перекоса по `type` → `skew_by_type.json` |
| `src/charts.py` | 4 PNG (matplotlib, Agg) |
| `src/report.py` | HTML-отчёт без CDN (base64 PNG), фильтры topic/repo, insights |
| `src/orchestrator.py` | DAG, run_stage, task_log.jsonl, run_summary.json, timings.csv, alerts |
| `src/repo_report.py` | отчёт по одному репозиторию: 9 PNG + автономный HTML с пояснениями; CLI `python -m src.repo_report owner/repo` |
| `src/run_repo.py` | полный цикл одного репозитория: `parse_repo`, `make_cfg` (изоляция путей, окно, тема или `other`), `download_missing_raw` → `Orchestrator` (9 стадий) → `RepoReport`; CLI `python -m src.run_repo owner/repo [--start --end] [--base-url]` |
| `src/main.py` | CLI: `--stage <имя>` и `--full` |

## Конфигурация

Единый `configs/pipeline_config.json` (D7): `source` (base_url оригинала, window, hours),
`paths` (raw/clean/rejected/silver/gold/reports/state), `partition_by = event_month`,
`quality_thresholds`, `allowed_event_types` (14), `topics_mapping` (26 репо × 4 темы),
`sparse_threshold = 50`. Пороги, пути и списки — только из конфига (без хардкода).

## Модель данных

Полный словарь таблиц и полей (зачем каждое поле, типы, объёмы строк) и схема-звезда/снежинка БД
— `docs/DATA_DICTIONARY.md`; готовые промпты для перерисовки схем — `docs/SCHEMA_PROMPT.md`.
Кратко (актуальный прогон 18.12.2026): факт `fact_events` (150 007 строк, одна строка = одно событие,
**23 колонки** Silver) + измерения `dim_event_type` (13), `dim_repo` (26, → `dim_topic` — ветка снежинки),
`dim_actor` (34 680, из них 24 бота), `dim_date` (831, ключ `event_date × hour`), `dim_topic` (4);
поверх — 5 Gold-витрин: `daily_mart` (140), `repo_mart` (799), `topic_mart` (140), `actor_mart` (36 225),
`pr_mart` (7 199; `opened_at = COALESCE(min(pr_created_at), min(created_at события opened))`, `merged = true`
у 2 162). Расширенные поля Silver: `pr_created_at`, `issue_number`, `issue_created_at`, `review_state`
(`pr_number` также у PullRequestReviewEvent / PullRequestReviewCommentEvent).

![Звезда DWH](schemes/01_star_dwh.png)

![Gold-витрины](schemes/02_gold_marts.png)

## DAG оркестратора

`extract → transform → quality → silver → gold → reconcile → metrics → charts → report`

- `extract` в DAG — проверка покрытия RAW манифестом без сети (скачивание — CLI `src.extract`).
- `context` — словарь `results` в `run_summary.json` (результат каждой стадии).
- В `reports/task_log.jsonl` — по строке на задачу (`task`, `started_at`, `finished_at`, `status`, `details`).
- `reports/timings.csv` — `task,seconds` каждой задачи.
- При FAIL Data Quality Gate задачи после quality помечаются `skipped`, `bi_report.html` не создаётся,
  в `alerts.json` добавляются записи `SKIPPED`; статус запуска — `quality_failed`.

## Подзадача «полный цикл по одному репозиторию» (src/run_repo.py)

```
uv run python -m src.run_repo owner/repo [--start YYYY-MM-DD] [--end YYYY-MM-DD] [--base-url URL]

parse_repo (owner/repo | https://github.com/owner/repo(.git))
    → make_cfg (deepcopy pipeline_config: окно = --start/--end; topics_mapping = {repo: тема или other};
                paths → data/runs/<slug>/{clean,rejected,silver,gold,state}, reports/runs/<slug>/;
                max_rejected_ratio = 0.5 — срез одного репо)
    → download_missing_raw (data/raw общий: sha256 совпал → skip; иначе GET source.base_url/--base-url)
    → Orchestrator (те же 9 стадий DAG) → reports/runs/<slug>/…
    → RepoReport (фильтр Silver по repo_name без учёта регистра) → …/repo_report/report.html + 9 PNG
```

- Изоляция: RAW общий (`data/raw` + `raw_manifest.json`), результаты прогона — в `data/runs/<slug>/`
  и `reports/runs/<slug>/`; основной прогон (`data/clean`, `data/gold`, `reports/*`) не затрагивается.
- Факт демо (18.12.2026): `pytorch/pytorch --start 2025-01-01 --end 2025-01-02` — 48 файлов RAW
  (48 skipped, сеть не трогалась), transform 51,5 с: 2 021 clean / 0 rejected, quality PASS,
  gold fact 2 021 / dim_actor 214 / pr_mart 113, reconcile passed 3/3, bi_report.html +
  `repo_report/report.html` (9 PNG); первый прогон ~2 мин 15 с, повторный ~31 с (transform NOOP).
- Факт полного прогона (19.12.2026): `pytorch/pytorch --start 2025-01-01 --end 2025-02-04` — 840 файлов
  RAW (докачаны 9 часов 2025-02-04 h15–23), transform 4 513 с: 62 331 clean / 93 rejected, quality PASS
  (WARN `payload_size_sane`), gold fact 62 331 / dim_actor 2 484 / dim_date 838 / pr_mart 2 238,
  reconcile 3/3; отчёты — `reports/runs/pytorch__pytorch/` (демо-папка перезаписана полным прогоном).
  9 докачанных файлов затем удалены из `data/raw` (вместе с записями манифеста), чтобы базовый срез
  оставался воспроизводимым: после отката `python -m src.main --full` — `status ok`, 150 007.
- Ограничение данных: в окне 2025-01-01…2025-02-04 и на HF-зеркале 2025-06-01…07 у аккаунта
  FelixTheCatW 0 событий (скан всех файлов); декабрьский поток 2026 деградирован (~5 тыс. событий/час,
  нет PushEvent/CreateEvent/DeleteEvent; у `study-etl` за 1–16.12 одно событие → quality FAIL), полноценный
  архив 2026 — апрель–июнь (`ai-diploma-konys_yl88` — 19 событий 12–29.04.2026). `data.gharchive.org`
  сейчас отдаёт ~2 МБ/с, зеркало HF — ~8 МБ/с (передаётся через `--base-url`).

![Цикл по одному репозиторию](schemes/04_repo_flow.png)

## Ограничения платформы и источника

- Spark 4.0.1 требует Java 17+ (class file 61): при `JAVA_HOME` на Java 11 падает `UnsupportedClassVersionError`;
  `get_spark()` сам подставляет установленный JDK 17 (`C:\Program Files\Microsoft\jdk-17*`), если `JAVA_HOME` старее.
- Windows + Python 3.14 + pyspark 4.0.1: Python-воркеры Spark падают (`SIGHUP` в `pyspark/daemon.py`),
  поэтому используются только JVM-операции (чтение json/parquet, DataFrame API, Spark SQL),
  без createDataFrame/RDD/UDF; тестовые фикстуры — файлы + `spark.read.schema(...)`.
- Диск `D:` — HDD (~28 МБ/с): полный проход 74 ГБ RAW ≈ 89 мин (перепрогон 18.12 после расширения
  Silver — 97 мин); остальные стадии — секунды (весь `--full` — ~44 с).
- `df.persist()` в Spark 4 требует прогрева (`df.count()`) — иначе следующая запись перечитывает RAW.
- `data.gharchive.org`: 9 часов 2025-02-04 h15–23 не входили в базовый прогон (докачаны 19.12.2026 для
  прогона pytorch/pytorch на 840 файлах, затем удалены из `data/raw` — базовый срез 831); в отдельные
  периоды хост жёстко
  троттлит тело ответа (~0,45 КБ/с на соединение, 8 соединений ~4,5 КБ/с); зеркало HF
  `shivank21/gh_archive_june_week1` (2025-06-01…07) отдаёт ~8 МБ/с на файл.
