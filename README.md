# Итоговая работа блока 10 — ETL и BI по GH Archive

Воспроизводимый ETL/BI-пайплайн по событиям GitHub (`RAW → CLEAN/REJECTED → Quality Gate →
Silver Parquet → Gold-витрины → KPI + PNG + HTML + final_report.json`).

- `docs/spec_gh_archive_etl_bi.md` — входная спецификация (как есть).
- `docs/plan.md` — план работ и принятые решения (D1–D6).
- Сейчас реализован слой **Extract**: скачивание часовых файлов GH Archive, фильтрация
  событий по репозиторию/пользователю, манифест с sha256 и идемпотентность (NOOP).

## Подготовка

```
uv sync
```

## Тесты

```
uv run pytest -q                          # полный прогон (43 passed, 2 skipped)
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

Файлы лежат в `configs/<имя>.json`; имя конфига в CLI — это имя файла без расширения.

- `repositories` — 14 репозиториев из спецификации, 4 темы (`ml`, `transformers`, `cnn`,
  `diffusion`), `sparse_threshold = 50`, источник — зеркало HF
  `shivank21/gh_archive_june_week1` (в наличии только 2025-06-01…2025-06-07).
- `repositories_gharchive` — те же репозитории/окно/пороги, но источник — оригинальный
  `https://data.gharchive.org/`.

Поля конфига: `source.base_url` (источник), `source.window` (`start`/`end`, YYYY-MM-DD),
`source.hours` (список часов UTC или `null` — все 24), `topics_mapping` (repo → topic),
`sparse_threshold`.

## Запуск скачивания (CLI)

```
uv run python -m src.extract --help
```

```
uv run python -m src.extract --config repositories --topics diffusion \
    --hours 10 --start 2025-06-03 --end 2025-06-03
```

Параметры:

| Флаг | Смысл |
|---|---|
| `--config` / `-c` | имя конфига из `configs/` (по умолчанию `repositories`) |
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
uv run python -m src.extract --config repositories_gharchive --repos roboticcam/machine-learning-notes --start 2025-01-01 --end 2025-02-04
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

- `--config repositories_gharchive` — `base_url` = `https://data.gharchive.org/` (оригинал) из конфига;
- `--start`/`--end` переопределяют окно из конфига (там сейчас 2025-01-01…2026-12-01);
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
configs/            конфиги (repositories.json, repositories_gharchive.json)
docs/               спецификация и план
src/config.py       загрузка конфига по имени (ConfigError, load_config, load_repositories)
src/extract.py      GHArchiveDownloader, download_from_config, CLI (python -m src.extract)
tests/              pytest: локальный ThreadingHTTPServer, манифест, NOOP, ретраи, CLI
data/raw/           сырые часовые файлы и манифест (не в git)
```
