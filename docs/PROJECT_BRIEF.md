# PROJECT_BRIEF — GH Archive ETL/BI

## Цель

Воспроизводимый ETL/BI-пайплайн по потоку событий GitHub (GH Archive): RAW → Transform (очистка и
приведение типов: CLEAN/REJECTED с причиной отклонения) → Data Quality Gate (журнал качества) →
Silver Parquet → DWH/Gold-витрины → KPI + PNG + HTML-отчёт + сверки.

![Обзор проекта](schemes/06_overview.png)

## Источник и объём

- Источник: `https://data.gharchive.org/` (оригинал), часовые файлы `YYYY-MM-DD-H.json.gz`.
- Окно: 2025-01-01 … 2025-02-04 (35 суток, 840 часовых файлов; базовый прогон обработал 831 — нет часов
  2025-02-04 h15–23 из-за троттлинга хоста; 9 часов были докачаны 19.12.2026 для полного прогона
  `run_repo pytorch/pytorch --start 2025-01-01 --end 2025-02-04` (840 файлов, 62 331 событие, отчёты в
  `reports/runs/pytorch__pytorch/`) и затем удалены из `data/raw`; базовый прогон и все числа ниже — на 831 файле).
- RAW: 74 ГБ (HDD, чтение ~89 мин на 12 gz-задачах), 174 996 209 строк в манифесте.
- Репозитории: 26 (14 из спецификации + 12 активных), 4 темы: ml, transformers, cnn, diffusion
  (`topics_mapping` в `configs/pipeline_config.json`).
- Transform: очистка и приведение типов только mapped-событий (D9); допустимые типы: 14 (`allowed_event_types`).

## Слои

| Слой | Путь | Формат | Объём |
|---|---|---|---|
| RAW | `data/raw/YYYY-MM-DD/H.json.gz` + `raw_manifest.json` | gz JSONL | 831 файл, 74 ГБ |
| REJECTED | `data/rejected/` | JSONL, причина отклонения (`reject_reason`) | 110 строк |
| CLEAN | `data/clean/` | Parquet, 13 файлов | 150 007 строк |
| SILVER | `data/silver/event_month=YYYY-MM/` | Parquet, 2 партиции, 23 колонки | 150 007 строк |
| DWH | `data/gold/dwh/` | Parquet: fact_events (23 колонки) + 5 dim_* (13 / 26 / 34 680 / 831 / 4) | fact 150 007 |
| GOLD | `data/gold/<mart>/` | Parquet: 5 витрин | 140 / 799 / 140 / 36 225 / 7 199 |

![Пайплайн слоёв](schemes/03_pipeline.png)

## Transform и Data Quality Gate

- **Transform** — очистка и приведение типов (timestamp UTC, числовые id, boolean-флаг merge),
  расчёт базовых признаков (`event_date`, `event_hour`, `event_month`), разворот `payload` в плоские
  признаки. Вход — RAW (неизменяемые часовые пакеты), выход — CLEAN (принятые строки) и REJECTED
  (отклонённые строки с причиной отклонения: `parse_error`, `missing_required_field:<field>`,
  `invalid_timestamp`, `unknown_event_type`). Пакеты обрабатываются инкрементально: checkpoint по
  SHA-256 пакета, повторный запуск без изменений — NOOP (идемпотентность), `--simulate-failure`
  имитирует сбой и пакет переобрабатывается заново.
- **Data Quality Gate** — 6 проверок: дубли ID, пропуски обязательных полей, корректность диапазонов
  `payload_size`, окно дат, непустой CLEAN, доля REJECTED в пределах порога. Результат — журнал
  качества `quality_log.json` (правило, значение, порог, статус PASS/WARN/FAIL) и журнал алертов
  `alerts.json`; при FAIL конвейер останавливается до сборки отчёта (Report пропускается, статус
  `quality_failed`).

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
uv run python -m src.main --full                               # весь DAG (9 стадий), ~44 с (Spark 12 ядер)
uv run python -m src.main --stage silver|gold|reconcile|metrics|charts|report
uv run python -m src.repo_report pytorch/pytorch               # отчёт по одному репозиторию (9 PNG + HTML)
uv run python -m src.run_repo pytorch/pytorch --start 2025-01-01 --end 2025-01-02  # весь цикл по одному репо
uv run pytest -q                                               # 70 passed, 2 skipped
```

## Артефакты

`reports/`: `quality_log.json`, `alerts.json`, `final_report.json`, `baseline_kpi.json`,
`metrics_dictionary.json`, `dashboard_spec.json`, `business_insights.json`, `report_config.json`,
`task_log.jsonl`, `run_summary.json`, `timings.csv`, `bi_report.html`, `charts/*.png`,
`project_readiness.json`;
`reports/repos/<owner__repo>/report.html` + 9 PNG (`python -m src.repo_report owner/repo`: `pytorch/pytorch` —
60 780 событий, 35 дней, report.html 1,17 МБ; `ollama/ollama` — 18 337 событий);
`reports/runs/<owner__repo>/` — полный цикл по одному репозиторию (`python -m src.run_repo owner/repo
[--start --end] [--base-url]`; демо `pytorch/pytorch` 2025-01-01…2025-01-02 — 2 021 событие, `bi_report.html`,
`charts/*.png`, `repo_report/report.html` + 9 PNG, `final_report.json` и др.);
`data/runs/<owner__repo>/` — изолированные clean/rejected/silver/gold/state; `state/checkpoint.json`.

## Документация

`docs/DATA_DICTIONARY.md` — описание всех таблиц и полей БД (что означает и зачем каждое поле) и
схема-звезда/снежинка: факт `fact_events` (23 колонки) + 5 измерений (`dim_event_type`, `dim_repo` → `dim_topic`,
`dim_actor`, `dim_date`, `dim_topic`) + 5 Gold-витрин (включая `pr_mart` 7 199).
`docs/SCHEMA_PROMPT.md` — промпты для генерации схем-изображений (Nano Banana Pro / Gemini 3 Pro Image и
аналоги): 6 листов 16:9 — звезда DWH, Gold-витрины, пайплайн, цикл по репозиторию, карта отчётов, обзор;
плюс правка одной репликой, советы и чек-лист приёмки; готовые картинки — в `docs/schemes/`. Остальное: `ARCHITECTURE.md`,
`DATA_CONTRACT.json`, `ACCEPTANCE_CRITERIA.md`, `DEFENSE_PLAN.md`, `plan.md` (решения D1–D28), `README.md`.

## Ограничения

- Объём малый для выводов об ускорениях Spark (10.7): рассуждения о `repartition`/`broadcast`
  на 150 тыс. строк не доказываются — зафиксировано в README и `timings.csv`; при этом broadcast join
  `dim_repo` в `repo_mart` и замер перекоса по `type` (`skew_by_type.json`) выполнены явно.
- `payload_size` берётся только у PushEvent (payload.size = число коммитов).
- `merge_days` считается только когда есть и `pr_merged_at`, и `pr_created_at` (payload); «сырой» merge rate по флагу `merged` занижен для репозиториев со служебным merge-ботом (pytorch: pytorchmergebot закрывает PR без флага).
- Topic Momentum — DoD (D5), последний день окна неполный.
- Сбой/недоступность `data.gharchive.org`: 9 часов 2025-02-04 h15–23 не входили в базовый прогон
  (докачаны 19.12.2026 для полного прогона pytorch/pytorch на 840 файлах, затем удалены из `data/raw` —
  базовый срез 831/150 007 воспроизводим); в отдельные периоды хост
  отдаёт ~0,45 КБ/с на соединение (новые даты из него за разумное время не скачать), HF-зеркало
  2025-06-01…07 — ~8 МБ/с.
- Тестовый аккаунт владельца (FelixTheCatW): в окне 2025-01-01…2025-02-04 и на HF-зеркале 2025-06-01…07
  событий 0 (скан всех файлов) — демо-прогон `run_repo` сделан на `pytorch/pytorch`. В 2026 декабрьский поток
  GH Archive деградирован (у `study-etl` за 1–16.12 одно событие → FAIL Data Quality Gate); полноценный архив 2026 —
  апрель–июнь (`ai-diploma-konys_yl88` — 19 событий 12–29.04.2026; `infomath-study` — 14 событий 7.06–2.07.2026).
- Для среза одного репозитория порог `max_rejected_ratio` ослаблен до 0,5 (в REJECTED попадают и глобальные
  битые строки raw; остальные правила качества без изменений).
