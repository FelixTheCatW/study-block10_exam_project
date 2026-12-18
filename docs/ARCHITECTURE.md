# ARCHITECTURE — GH Archive ETL/BI

## Поток данных

```
data.gharchive.org                 src/extract.py (GHArchiveDownloader, download_from_config)
        │  HTTP GET, sha256, NOOP
        ▼
data/raw/YYYY-MM-DD/H.json.gz + raw_manifest.json
        │  src/transform.py (Transformer): parse JSON, scope=mapped, reject_expr
        ├──► data/rejected/ (JSONL: id, type, created_at, repo_name, actor_login, reject_reason, raw, _file)
        └──► data/clean/ (Parquet, 16 файлов, кластеризовано по event_date)
                 │  src/quality.py (QualityGate): 6 правил → reports/quality_log.json, alerts.json
                 │  При FAIL — DAG останавливается (Report не собирается)
                 ▼
data/silver/event_month=YYYY-MM (Parquet, дедуп по id, dynamic overwrite)
                 │  src/dwh.py (Dwh): fact_events + dim_event_type/repo/actor/date/topic
                 │  src/marts.py (Marts): daily/repo/topic/actor/pr_mart (Spark SQL)
                 ▼
data/gold/{dwh,daily_mart,repo_mart,topic_mart,actor_mart,pr_mart}
                 │  src/reconcile.py (Reconcile): 3 проверки → reports/final_report.json
                 │  src/metrics.py (Metrics): 4 KPI + signature → baseline_kpi.json, metrics_dictionary.json
                 │  src/charts.py (Charts): heatmap / pareto / slope / funnel → reports/charts/*.png
                 │  src/report.py (Report): bi_report.html (автономный), dashboard_spec, insights, report_config
                 ▼
reports/* (артефакты); оркестрация — src/orchestrator.py (task_log, run_summary, timings.csv, alerts)
```

## Модули

| Модуль | Ответственность |
|---|---|
| `src/config.py` | загрузка `configs/<имя>.json`, валидация topics_mapping |
| `src/extract.py` | скачивание часовых файлов, манифест (sha256/размер/строки), фильтрация по цели, CLI |
| `src/spark_session.py` | локальный `SparkSession` (local[12], UI off, shuffle 24, HADOOP_HOME) |
| `src/checkpoint.py` | `state/checkpoint.json`: статусы файлов, pending, mark_failed |
| `src/transform.py` | RAW → CLEAN/REJECTED (23 колонки Silver: + pr_created_at, issue_number, issue_created_at, review_state), причины отказов, checkpoint, NOOP |
| `src/quality.py` | 6 правил §4.3, журнал и алерты, FAIL-статус |
| `src/silver.py` | дедуп id, `partitionBy(event_month)`, dynamic overwrite, NOOP |
| `src/dwh.py` | fact_events + dim_* (категории типов, is_bot) |
| `src/marts.py` | 5 витрин §4.5 на Spark SQL (temp view silver) |
| `src/reconcile.py` | 3 сверки §10 → `final_report.json` |
| `src/metrics.py` | KPI §8.1, signature §8.2, словарь, baseline |
| `src/charts.py` | 4 PNG (matplotlib, Agg) |
| `src/report.py` | HTML-отчёт без CDN (base64 PNG), фильтры topic/repo, insights |
| `src/orchestrator.py` | DAG, run_stage, task_log.jsonl, run_summary.json, timings.csv, alerts |
| `src/repo_report.py` | отчёт по одному репозиторию: 9 PNG + автономный HTML с пояснениями; CLI `python -m src.repo_report owner/repo` |
| `src/main.py` | CLI: `--stage <имя>` и `--full` |

## Конфигурация

Единый `configs/pipeline_config.json` (D7): `source` (base_url оригинала, window, hours),
`paths` (raw/clean/rejected/silver/gold/reports/state), `partition_by = event_month`,
`quality_thresholds`, `allowed_event_types` (14), `topics_mapping` (26 репо × 4 темы),
`sparse_threshold = 50`. Пороги, пути и списки — только из конфига (без хардкода).

## Модель данных

Полный словарь таблиц и полей (зачем каждое поле, типы, объёмы строк) и схема-звезда/снежинка БД
— `docs/DATA_DICTIONARY.md`. Кратко: факт `fact_events` (одна строка = одно событие, 19 колонок из
Silver) + измерения `dim_event_type`, `dim_repo` (→ `dim_topic` — ветка снежинки), `dim_actor`,
`dim_date` (event_date × hour), `dim_topic`; поверх — 5 Gold-витрин: `daily_mart`, `repo_mart`,
`topic_mart`, `actor_mart`, `pr_mart`.

## DAG оркестратора

`extract → transform → quality → silver → gold → reconcile → metrics → charts → report`

- `extract` в DAG — проверка покрытия RAW манифестом без сети (скачивание — CLI `src.extract`).
- `context` — словарь `results` в `run_summary.json` (результат каждой стадии).
- В `reports/task_log.jsonl` — по строке на задачу (`task`, `started_at`, `finished_at`, `status`, `details`).
- `reports/timings.csv` — `task,seconds` каждой задачи.
- При `Quality = FAIL` задачи после quality помечаются `skipped`, `bi_report.html` не создаётся,
  в `alerts.json` добавляются записи `SKIPPED`; статус запуска — `quality_failed`.

## Ограничения платформы

- Windows + Python 3.14 + pyspark 4.0.1: Python-воркеры Spark падают (`SIGHUP` в `pyspark/daemon.py`),
  поэтому используются только JVM-операции (чтение json/parquet, DataFrame API, Spark SQL),
  без createDataFrame/RDD/Python-UDF; тестовые фикстуры — файлы + `spark.read.schema(...)`.
- Диск `D:` — HDD (~28 МБ/с): полный проход 74 ГБ RAW ≈ 89 мин; остальные стадии — секунды.
- `df.persist()` в Spark 4 требует прогрева (`df.count()`) — иначе следующая запись перечитывает RAW.
