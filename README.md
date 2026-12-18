# Итоговая работа блока 10 — ETL и BI по GH Archive

Воспроизводимый ETL/BI-пайплайн по событиям GitHub (`RAW → CLEAN/REJECTED → Quality Gate →
Silver Parquet → Gold-витрины → KPI + PNG + HTML + final_report.json`).

- `docs/spec_gh_archive_etl_bi.md` — входная спецификация (как есть).
- `docs/plan.md` — план работ и принятые решения (D1–D11).
- Реализованы стадии **Extract** (скачивание, манифест, NOOP), **Transform** (CLEAN/REJECTED)
  и **Quality Gate** (6 правил, quality_log.json, alerts.json).

## Подготовка

```
uv sync
```

## Тесты

```
uv run pytest -q                          # полный прогон (54 passed, 2 skipped)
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
docs/               спецификация и план
src/config.py       загрузка конфига по имени (ConfigError, load_config, load_repositories)
src/extract.py      GHArchiveDownloader, download_from_config, CLI (python -m src.extract)
src/spark_session.py локальный SparkSession (local[12], HADOOP_HOME)
src/checkpoint.py   state/checkpoint.json: load/save/pending/mark_failed
src/transform.py    Transformer: RAW → CLEAN (Parquet) / REJECTED (JSONL), §4.2
src/quality.py      QualityGate: 6 правил §4.3 → quality_log.json, alerts.json
src/silver.py       Silver Parquet §4.4: дедуп по id, dynamic overwrite партиций event_month
src/dwh.py          DWH §6: fact_events + dim_event_type/repo/actor/date/topic (data/gold/dwh)
src/marts.py        Gold-витрины §4.5 (Spark SQL по temp view silver): daily/repo/topic/actor/pr_mart
src/reconcile.py    сверки §10 → reports/final_report.json
src/main.py         CLI стадий: python -m src.main --stage transform|quality|silver|gold|reconcile
tests/              pytest: extract (локальный HTTP-сервер), конфиг, transform, quality, silver, marts, reconcile
data/raw/           сырые часовые файлы и манифест (не в git)
data/clean, data/rejected, state/, reports/ — результаты стадий (не в git)
```

## Transform и Quality Gate

```
uv run python -m src.main --stage transform
uv run python -m src.main --stage quality
uv run python -m src.main --stage transform --simulate-failure 2025-01-15-3.json.gz
```

- `transform` читает ещё не обработанные raw-файлы окна (по `state/checkpoint.json` и sha256
  из `raw_manifest.json`), пишет `data/clean/` (Parquet, 16 файлов, кластеризовано по `event_date`) и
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
  `actor_mart`, `pr_mart` (Spark SQL, temp view `silver`). `merge_days = datediff(merged_at,
  opened_at)`; PR без `action=opened` в окне → `opened_at`/`merge_days` = null, `merged` = true.
- `reconcile` считает 3 сверки §10 (count CLEAN=Silver=витрины; сумма `payload_size` PushEvent =
  `commits_sum`; distinct repo + отсутствие дублей id) → `reports/final_report.json`
  (`check`, `expected`, `actual`, `status`).

## Прогон по окну 2025-01-01…2025-02-04 (факт)

- `transform` по 831 файлу (74 ГБ HDD): **89 мин**, результат
  `{'files': 831, 'rows_clean': 150007, 'rows_rejected': 110, 'status': 'done'}`;
  `data/clean` 4,0 МБ (Parquet, snappy), `data/rejected` 34 КБ (JSONL).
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
  `topic_mart` 140, `actor_mart` 36 225, `pr_mart` 6 870.
- `reconcile` (18 с): PASS, 3/3 — count 150 007 (CLEAN/Silver/daily_mart/topic_mart);
  commits_sum 913 397 (PushEvent payload_size = daily_mart = topic_mart); 26 репо = dim_repo, дублей id 0.
- Определения: `push_events` = PushEvent; `pr_events` = PullRequestEvent + PullRequestReview(Comment)Event;
  `issue_events` = IssuesEvent + IssueCommentEvent; `discussion_ratio` = (IssuesEvent + IssueCommentEvent +
  PullRequestReviewEvent)/все; `pr_opened` = PullRequestEvent action=opened; `pr_merged` = PullRequestEvent
  action=closed & pr_merged; `merge_rate` = pr_merged/pr_opened (null при 0 открытых); `commits_sum` =
  sum(payload_size) PushEvent (0 если пусто).
