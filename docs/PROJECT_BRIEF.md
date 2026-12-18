# PROJECT_BRIEF — GH Archive ETL/BI

## Цель

Воспроизводимый ETL/BI-пайплайн по потоку событий GitHub (GH Archive): RAW → CLEAN/REJECTED →
Quality Gate → Silver Parquet → DWH/Gold-витрины → KPI + PNG + HTML-отчёт + сверки.

## Источник и объём

- Источник: `https://data.gharchive.org/` (оригинал), часовые файлы `YYYY-MM-DD-H.json.gz`.
- Окно: 2025-01-01 … 2025-02-04 (35 суток, 840 часовых файлов; обработано 831 — нет часов
  2025-02-04 h15–23 из-за троттлинга хоста, они подхватятся при следующем transform).
- RAW: 74 ГБ (HDD, чтение ~89 мин на 12 gz-задачах), 174 996 209 строк в манифесте.
- Репозитории: 26 (14 из спецификации + 12 активных), 4 темы: ml, transformers, cnn, diffusion
  (`topics_mapping` в `configs/pipeline_config.json`).
- Парсинг: только mapped-события (D9); допустимые типы: 14 (`allowed_event_types`).

## Слои

| Слой | Путь | Формат | Объём |
|---|---|---|---|
| RAW | `data/raw/YYYY-MM-DD/H.json.gz` + `raw_manifest.json` | gz JSONL | 831 файл, 74 ГБ |
| REJECTED | `data/rejected/` | JSONL (`reject_reason`) | 110 строк |
| CLEAN | `data/clean/` | Parquet, 16 файлов | 150 007 строк |
| SILVER | `data/silver/event_month=YYYY-MM/` | Parquet, 2 партиции | 150 007 строк |
| DWH | `data/gold/dwh/` | Parquet: fact_events + 5 dim_* | fact 150 007 |
| GOLD | `data/gold/<mart>/` | Parquet: 5 витрин | 140 / 799 / 140 / 36 225 / 6 870 |

## KPI (baseline, 2025-01-01…2025-02-04)

- Development Pulse = 26 097,06 коммитов/день; Community Engagement = 0,400488;
  Contributor Breadth = 231,18 акторов на 1000 событий; Topic Momentum (DoD, последний день):
  cnn +5,3 %, diffusion −37,5 %, ml −35,9 %, transformers −32,1 % (последний день неполный).
- Signature: noise ratio 0,147946; discussion ratio 0,327911; PR merge rate 0,413269;
  merge velocity 1 дн.; commit size 41,157; star velocity 840,69/день; fork→PR 1,330478;
  концентрация топ-10 акторов 0,359563; релизы: 2025-01 — 27, 2025-02 — 1.

## Запуск

```
uv sync
uv run python -m src.extract --config pipeline_config          # скачивание (сеть, NOOP при наличии)
uv run python -m src.main --full                               # весь DAG, ~44 с (Spark 12 ядер)
uv run python -m src.main --stage silver|gold|reconcile|metrics|charts|report
uv run pytest -q                                               # 60 passed, 2 skipped
```

## Артефакты

`reports/`: `quality_log.json`, `alerts.json`, `final_report.json`, `baseline_kpi.json`,
`metrics_dictionary.json`, `dashboard_spec.json`, `business_insights.json`, `report_config.json`,
`task_log.jsonl`, `run_summary.json`, `timings.csv`, `bi_report.html`, `charts/*.png`,
`project_readiness.json`, `repos/<owner__repo>/report.html` + 9 PNG (отчёт по одному репозиторию,
`python -m src.repo_report owner/repo`, пример — `pytorch/pytorch`); `state/checkpoint.json`.

## Документация

`docs/DATA_DICTIONARY.md` — описание всех таблиц и полей БД (что означает и зачем каждое поле) и
схема-звезда/снежинка: факт `fact_events` + 5 измерений (`dim_event_type`, `dim_repo` → `dim_topic`,
`dim_actor`, `dim_date`, `dim_topic`) + 5 Gold-витрин. Остальное: `ARCHITECTURE.md`,
`DATA_CONTRACT.json`, `ACCEPTANCE_CRITERIA.md`, `DEFENSE_PLAN.md`, `README.md`.

## Ограничения

- Объём малый для выводов об ускорениях Spark (10.7): рассуждения о `repartition`/`broadcast`
  на 150 тыс. строк не доказываются — зафиксировано в README и `timings.csv`.
- `payload_size` берётся только у PushEvent (payload.size = число коммитов).
- `merge_days` считается только когда есть и `pr_merged_at`, и `pr_created_at` (payload); «сырой» merge rate по флагу `merged` занижен для репозиториев со служебным merge-ботом (pytorch: pytorchmergebot закрывает PR без флага).
- Topic Momentum — DoD (D5), последний день окна неполный.
- Сбой/недоступность `data.gharchive.org`: 9 часов 2025-02-04 не докачаны.
