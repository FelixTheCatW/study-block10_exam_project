# План выполнения итоговой работы: ETL и BI-анализ активности репозиториев (GH Archive)

Дата: 16.12.2026.
Входная спецификация: `docs/spec_gh_archive_etl_bi.md` (сохранена как есть, п. 0–12).
Статус на 18.12.2026: **выполнено** — пайплайн реализован, прогнан и протестирован (70 passed, 2 skipped);
см. журнал решений D1–D28 (раздел 8) и раздел 10. Разделы 1–9 — исходный план и история согласований.

---

## 0. Резюме

Спецификация самодостаточна по составу артефактов и точно ложится на занятия 10.1–10.12. Но её
опорные допущения (источник `data.gharchive.org`, окно «3 дня по 2–4 часа», список из 14 репозиториев)
на проверке оказались проблемными:

1. `data.gharchive.org` отдаёт данные со скоростью ~1,2 КБ/с на соединение, а данные 2026 года
   деградированы по объёму (~3 тыс. событий/час вместо ~150 тыс.). На этом источнике целевая
   аналитика по 14 репозиториям не набирает статистики.
2. Рабочий полный набор (зеркало GH Archive на Hugging Face, 2025-06-01…07) скачивается быстро,
   но окно «6–12 часовых файлов» даёт ~70–150 событий по всем 14 репозиториям — мало для KPI,
   Pareto и воронки.
3. Даже за полные сутки 13 из 14 репозиториев попадают в правило `sparse` (< 50 событий),
   а 83 % событий приходятся на `huggingface/transformers`.
4. Ряд формул KPI (Topic Momentum WoW, Release Cadence по месяцам, PR Merge Velocity через
   join opened↔closed) на 3-дневном окне невычислимы или теряют данные.

Ниже — факты проверок, набор решений и план из 8 фаз с критериями приёмки.

---

## 1. Решения, требующие подтверждения (D1–D6)

| # | Вопрос | Варианты | Рекомендация |
|---|---|---|---|
| D1 | Источник и окно дат | **1)** зеркало GH Archive на Hugging Face, окно 2025-06-01…03 (полный объём, 65 МБ/файл, 8–11 с/файл); 2) `data.gharchive.org`, 2026-12 (деградированные данные, ~1,2 КБ/с) | **1** |
| D2 | Объём окна | **1)** 3 дня × 24 ч = 72 файла, 4,6 ГБ, ~870 событий целевых репо; 2) 3 дня × 4 ч = 12 файлов, 0,8 ГБ, ~145 событий; 3) 7 дней × 24 ч = 168 файлов, 12,8 ГБ, ~2 000 событий | **1** |
| D3 | Список репозиториев | **1)** 14 из спеки + расширение активными репо по темам (кандидаты проверяются пробой в фазе 0); 2) строго 14 из спеки | **1** |
| D4 | Что хранить в Silver | **1)** только события целевых репозиториев (`scope=mapped`, сверки и витрины по ним); 2) все события потока (24 млн строк за 3 дня, ~несколько ГБ) | **1** |
| D5 | Topic Momentum | **1)** день-к-дню (DoD) внутри окна, с явной оговоркой в README и словаре; 2)** по часам; 3) оставить `null` и пояснить, что недельная метрика недоступна | **1** |
| D6 | Определения PR-метрик | **1)** Merge Rate = merged&closed / opened в окне; Merge Velocity = медиана (`merged_at − payload.pull_request.created_at`) по closed+merged событиям; 2) строго по спеке (join opened↔closed, merge rate = closed&merged / opened) | **1** |

Обоснование по каждому пункту — в разделе 2.

---

## 2. Результаты проверки (факты от 16.12.2026)

### 2.1. Окружение

| Параметр | Факт |
|---|---|
| CPU / RAM | 12 vCPU, 64 ГБ (свободно ~40 ГБ) |
| Диск | D: свободно 74 ГБ (93 % занято) |
| Java | OpenJDK 17.0.21.1 LTS, `JAVA_HOME=C:\Program Files\Microsoft\jdk-17.0.21.103-hotspot` |
| Spark | 4.0.1 установлен в `d:\study\etl\study-etl\.venv`; smoke-тест: чтение `.json.gz` → `show` → запись Parquet → temp view → SQL → `collect` → `toPandas` — **успешно** на Python 3.14, `local[4]` |
| HADOOP_HOME | `C:\hadoop` (Machine), `winutils.exe` и `hadoop.dll` на месте. **В bash-окружении Hermes переменная пуста** — при запуске задавать явно, иначе запись Parquet падает с `HADOOP_HOME and hadoop.home.dir are unset` (проверено: без переменной падение, с ней — успех) |
| Проект | `uv 0.12.19`; `.venv` проекта — Python 3.14.0, внутри только `pip`; git-репозиторий чистый, один коммит `init` |

### 2.2. Доступность источника

| Источник | Замер | Вывод |
|---|---|---|
| `data.gharchive.org` (HEAD) | 24/24 файлов за 2026-12-15 существуют; **час в URL — без ведущего нуля** (`…-0.json.gz`, `…-9.json.gz`) | доступен |
| `data.gharchive.org` (GET) | 1,2–1,7 КБ/с на соединение; 32 параллельных диапазона дают ~28 КБ/с, но после ~1 МБ скорость обваливается; файл 3,6 МБ за 10 мин не скачался | для окна не годится |
| Объём 2026 | 2,8–4,0 МБ/час (≈2,5–3 тыс. событий/час по публичному `play.clickhouse.com`, таблица `github_events`) против 60–68 МБ/час за 2025-06 | GH Archive деградирован (блог OpenDigger, 04.12.2026: с 23.05.2025 потери событий; 27.10.2026 файл ~2 900 записей против 657 658 в полном архиве) |
| Срез 14 репозиториев в 2026 | за 6 часовых файлов (3 дня × 10–11 UTC) в `github_events` — **1 событие** (`huggingface/diffusers`) | 2026-окно непригодно для сравнительного анализа |
| `gharchive.open-digger.net` | формат и пути совместимы, есть `.manifest.json` (sha256, event_count, per-minute counts); но 540 МБ/час и те же ~1,7 КБ/с | не годится |
| HF `shivank21/gh_archive_june_week1` | 2025-06-01…07, 24 файла/день, 60–68 МБ/файл, 168 файлов, 12,79 ГБ; скачивание 62,5 МБ за 8–11 с (≈6–9 МБ/с) | **рабочий источник** |
| Прочие хосты | HuggingFace ~9,4 МБ/с, GitHub releases ~3,9 МБ/с, PyPI ~0,5 МБ/с | сеть в целом работает; медленный именно gharchive-путь |

### 2.3. Что в данных (замеры по скачанным файлам 2025-06)

- Формат: gzip JSONL; поля `id, type, actor{id,login,display_login,…}, repo{id,name,url}, payload, public, created_at`; `payload` — **всегда dict** (142 826 из 142 826 в файле 2025-06-01-10), но fallback на строку в парсере оставляем по спеке.
- Объём: 142 826 событий за 2025-06-01-10; **3 554 024** события за полные сутки 2025-06-03.
- Дубликаты `id`: 12 за сутки 2025-06-03 (побайтно идентичные строки), 2 на файле 2025-06-06-10. Дедупликация по `id` содержательно нужна.
- Целевые 14 репозиториев за полные сутки 2025-06-03 — **291 событие**:

| Репозиторий | Событий/сутки | sparse (порог 50) |
|---|---:|---|
| huggingface/transformers | 241 | нет |
| huggingface/diffusers | 30 | да |
| lllyasviel/controlnet | 7 | да |
| josephmisiti/awesome-machine-learning | 3 | да |
| blinkdl/rwkv-lm | 2 | да |
| pjreddie/darknet | 2 | да |
| firmai/financial-machine-learning | 2 | да |
| jadore801120/attention-is-all-you-need-pytorch | 1 | да |
| roboticcam/machine-learning-notes | 1 | да |
| utkuozbulak/pytorch-cnn-visualizations | 1 | да |
| lengstrom/fast-style-transfer | 1 | да |
| chengchingwen/transformers.jl | 0 | да |
| karpathy/convnetjs | 0 | да |
| ZuzooVn/machine-learning-for-software-engineers | 0 | да |

- По темам за сутки: transformers ≈ 244, diffusion ≈ 37, ml ≈ 6, cnn ≈ 4.
- По типам (291): IssueComment 77, Watch 52, PullRequestReviewComment 47, PullRequestReview 38, Push 28, PullRequest 21 (opened 14 / closed 7, все closed — merged), Fork 11, Issues 10 (opened 6 / closed 4), Create 5, Delete 2, Release **0**. Уникальных акторов — 122.
- Push: `sum(size)=38`, `avg=1,36`, 27 из 28 push имеют `size=1`.
- PR Merge Velocity по payload: 7 merged-PR, `merge_days = [0.02, 0.09, 0.13, 5.82, 6.94, 5.84, 0.83]`; **4 из 7 созданы до начала окна** → join opened↔closed теряет их, payload-метод сохраняет все (D6).
- Боты: `github-actions[bot]` — 4 события из 291 (добавить `is_bot` в `dim_actor`).
- Дни окна 2025-06-01…03 — вс, пн, вт: heatmap «день недели × час» покроет только 3 дня недели (см. D2, вариант 3 — 7 дней).

### 2.4. Выводы из проверки

1. Окно из спеки (6–12 файлов) даёт ~70–150 событий — 4 KPI, Pareto топ-20 и воронка будут пустыми/шумными → предлагаю D2 = 3 дня × 24 ч.
2. Порог `sparse=50` отбросит 13 из 14 репозиториев, темы ml/cnn почти без данных → предлагаю D3 — расширить список активными репозиториями (кандидаты на 2025-06-03-10: `pytorch/pytorch` 15 событий/час, `tensorflow/tensorflow` 10, `mlflow/mlflow` 7, `vllm-project/vllm` 16, `NVIDIA/TensorRT-LLM` 25, `ggml-org/llama.cpp` 9, `ultralytics/ultralytics` 4; окончательный список — по пробе в фазе 0).
3. Topic Momentum WoW и Release Cadence по месяцам в 3-дневном окне неопределимы → D5 + переопределение Release Cadence по дням с пометкой «0 релизов».
4. PR Merge Velocity — считать по `payload.pull_request.created_at/merged_at`; join opened↔closed оставить как дополнительную проверку для PR, открытых внутри окна.
5. Стабильный источник — только HF-зеркало GH Archive; `data.gharchive.org` и `gharchive.open-digger.net` недоступны по скорости.

---

## 3. Рекомендуемая конфигурация (при D1–D6 = вариант 1)

- Окно: **2025-06-01 00:00Z — 2025-06-04 00:00Z**, 72 файла (24/день), источник — HF-зеркало (в `pipeline_config.json` поле `source.base_url`; список файлов генерируется из окна или задаётся явно).
- `topics_mapping`: 14 репозиториев из спеки (ключи в нижнем регистре для матчинга, оригинальное имя сохраняется) + расширение (финализируется по пробе).
- `sparse_threshold`: 50 (как в спеке); отчёт `repo_event_counts.csv` + отметка в `alerts.json`.
- `partition_by`: `event_month` (`2025-06`), `Silver scope = mapped`.
- Проверки согласованности (раздел 10 спеки) — по `mapped`-событиям; в `run_summary.json` фиксируются и общие объёмы потока (всего строк/часовых файлов), чтобы отчёт о качестве данных был полным.

---

## 4. Архитектура и модули

```
study-block10_exam_project/
  main.py                      CLI: --full | --stage extract|transform|quality|report | --simulate-failure <file>
  pyproject.toml               зависимости и настройки (ruff, pytest)
  configs/pipeline_config.json конфиг по разделу 9 спеки (+ D1–D6)
  src/
    config.py                  загрузка/валидация конфига; пути; никаких хардкодов
    extract.py                 скачивание, sha256, checkpoint, NOOP, retry
    transform.py               Spark: CLEAN / REJECTED, причины, производные поля, topic
    quality.py                 правила Data Quality Gate → quality_log.json, alerts
    spark_session.py           SparkSession local, настройки (shuffle, ui)
    silver.py                  дедуп по id, partitionBy(event_month), overwrite/append/NOOP
    dwh.py                     fact_events + dim_* (звезда), is_bot
    marts.py                   daily_mart, repo_mart, topic_mart, actor_mart, pr_mart
    metrics.py                 KPI + signature-метрики, zero-safe, metrics_dictionary.json
    charts.py                  heatmap, Pareto, slope/bump, funnel, stacked area, small multiples
    bi_report.py               report_config, KPI-карточки, drill-down, bi_report.html, insights
    orchestrator.py            DAG Extract→Transform→Quality→Report, task_log, alerts, run_summary
    reconcile.py               3 проверки → final_report.json
  tests/                       pytest на синтетических фикстурах
  data/raw/2025-06-01/<H>.json.gz …
  data/clean/  data/rejected/  data/silver/events/event_month=2025-06/  data/gold/<mart>/
  state/checkpoint.json
  reports/                     все JSON/PNG/HTML из раздела 9 спеки
  docs/                        spec_gh_archive_etl_bi.md, plan.md, PROJECT_BRIEF.md,
                               ARCHITECTURE.md, DATA_CONTRACT.json, baseline_kpi.json,
                               ACCEPTANCE_CRITERIA.md, DEFENSE_PLAN.md, project_readiness.json
  README.md
```

Соответствие модулей пунктам 10.1–10.12 — по таблице раздела 11 спеки; каждый модуль закрывает
указанный пункт и проверяется в фазе из раздела 5.

---

## 5. Фазы выполнения

Оценки — рабочие часы (без машинного времени скачивания/расчёта).

### Фаза 0. Каркас и окружение — 0.5 ч
- `pyproject.toml`: `pyspark==4.0.1`, `pandas`, `pyarrow`, `matplotlib`, `pytest`, `ruff`; установка через `uv sync` (pyspark тянет ~300 МБ с PyPI — 1–10 мин по скорости канала).
- Каталоги, `config.py`, `pipeline_config.json` по разделу 9 + решения D1–D6.
- Проба кандидатов в расширенный список репозиториев: 2 часовых файла из окна → `repo_event_counts` → фиксация списка.
- Smoke: `SparkSession(local[12])` читает `.json.gz`, пишет Parquet (с `HADOOP_HOME=C:\hadoop`).

**Приёмка:** `uv run python main.py --help` показывает стадии; smoke-скрипт пишет/читает Parquet; конфиг валидируется.

### Фаза 1. Extract, RAW, checkpoint — 1.5 ч (машинное время 5–15 мин)
- `extract.py`: генерация списка файлов из окна; загрузка `.part` → rename; sha256; `checkpoint.json` (file, sha256, status `done/failed/noop`, rows_clean, rows_rejected, processed_at); NOOP при совпадении хеша; `raw_manifest.json`.
- `main.py --simulate-failure <file>` — пометка `failed` (или обрезанный `.gz`) для демонстрации восстановления.
- RAW хранит исходный `.json.gz` без изменений.

**Приёмка:** 72 файла в `data/raw`; повторный запуск — 72 NOOP; после имитации сбоя файл перерабатывается; sha256 в checkpoint совпадает с `sha256sum`.

### Фаза 2. CLEAN / REJECTED + Data Quality Gate — 2 ч
- `transform.py` (Spark): чтение `text`, `from_json` по схеме события (payload — struct; fallback на строку/`parse_error`), правила REJECTED по 4.2 (`parse_error`, `missing_required_field:<field>`, `invalid_timestamp`, `unknown_event_type`), производные поля (`event_date`, `event_hour`, `event_month`, `payload_size`, `pr_action`, `pr_number`, `pr_merged`, `pr_merged_at`, `issue_action`, `release_tag`), `topic` по `topics_mapping` (матчинг по `lower(repo_name)`), CLEAN в Parquet (partitioned `event_date`), REJECTED в JSONL с `reject_reason`.
- `quality.py`: 6 проверок раздела 4.3 → `quality_log.json`; FAIL → `alerts.json`, Report пропускается; предупреждение на `payload_size < 0` и долю `> 1000`.

**Приёмка:** `quality_log.json` заполнен (правило/значение/порог/статус); доля REJECTED ≤ 5 %; CLEAN не пуст; null-доля обязательных полей ≤ 1 %; предупреждения пишутся.

### Фаза 3. Silver Parquet — 1.5 ч
- `silver.py`: `row_number()` по `id` (order by `created_at`) = 1 → сверка `count(distinct id) = count(*)`; `partitionBy("event_month")`; `overwrite` для полной пересборки, `append`/NOOP для уже записанной партиции; схема из 4.4.
- Имитация инкремента: добавляемый месяц/день, повторный запуск — NOOP.

**Приёмка:** партиция `event_month=2025-06`; дублей `id` 0; проверка № 1 спеки (CLEAN dedup = Silver = сумма `total_events` по витринам) проходит.

### Фаза 4. DWH-модель и Gold-витрины — 2 ч
- `dwh.py`: `fact_events` (гранулярность «одно событие — одна запись») + `dim_event_type` (с категориями push/pr/issue/watch/fork/release/other), `dim_repo` (repo_id, repo_name, topic), `dim_actor` (actor_id, actor_login, is_bot), `dim_date` (event_date, day_of_week, hour, month), `dim_topic`.
- `marts.py`: 5 витрин из 4.5; Spark SQL: CTE, JOIN, `RANK()` (actor_mart rank_in_topic), broadcast join `dim_repo`, `lag` для Star Velocity; `pr_mart` с `merge_days` (payload-метод по D6; join opened↔closed — как проверочный столбец для открытых внутри окна).

**Приёмка:** колонки и row counts витрин соответствуют 4.5; проверка № 2 (`sum(payload_size)` PushEvent = `commits_sum` в `daily_mart` и `topic_mart`); ссылочная целостность факт→измерения.

### Фаза 5. KPI, графики, HTML-отчёт — 2.5 ч
- `metrics.py`: 4 KPI (8.1) + signature-метрики (8.2); деление с защитой от нуля (null + пометка); `metrics_dictionary.json` (формула, единица, источник, оговорка), `baseline_kpi.json`.
- `charts.py`: heatmap `dayofweek×hour`; Pareto топ-20 акторов; slope/bump тем по дням (D5); воронка Watch→Fork→PR opened→PR merged; stacked area по типам; small multiples (6 репо). В отчёт минимум 2 PNG.
- `bi_report.py`: `report_config.json` (период/тема/репозиторий) → фильтры → KPI-карточки (WoW-дельта → DoD с оговоркой), drill-down по лидирующей теме/репо, `business_insights.json` (только из вычисленных значений), автономный `bi_report.html` (inline CSS, PNG через относительные ссылки или base64), `dashboard_spec.json`.

**Приёмка:** HTML открывается локально без сети; смена фильтра меняет KPI/таблицы/графики; 4 KPI-карточки + ≥ 2 PNG; insights не содержат утверждений вне данных.

### Фаза 6. Оркестрация, сверки, документы — 1.5 ч
- `orchestrator.py`: DAG Extract→Transform→Quality→Report, `context`, `task_log.jsonl`, `alerts.json`, `run_summary.json`, пропуск Report при FAIL Data Quality Gate; стадии вызываются через `main.py`.
- `reconcile.py`: 3 проверки раздела 10 → `final_report.json` (`check`, `expected`, `actual`, `status`).
- `timings.csv` + фрагменты `explain()`: `repartition`, `cache()/unpersist()`, broadcast, skew по `type`; в README — оговорка 10.7 о малом объёме.
- Документы 10.11: `PROJECT_BRIEF.md`, `ARCHITECTURE.md`, `DATA_CONTRACT.json`, `ACCEPTANCE_CRITERIA.md` (5 критериев), `README.md`, `DEFENSE_PLAN.md`, `project_readiness.json`.

**Приёмка:** один запуск `main.py --full` собирает все артефакты; при FAIL Data Quality Gate отчёт не собирается; `final_report.json` — все 3 проверки `passed`.

### Фаза 7. Тесты, повторный прогон, приёмка — 1 ч
- `pytest`: конфиг; extract (NOOP, хеш, восстановление); transform (все причины REJECTED); quality (FAIL-ветка); silver (дедуп, append/NOOP); формулы витрин и KPI на мини-фреймах; reconcile; отчёт.
- `ruff check`; полный прогон из чистого состояния (raw уже скачаны); фиксация чисел.

**Приёмка:** pytest и ruff зелёные; повторный запуск воспроизводит те же числа `final_report.json`; каталог артефактов полон.

**Итого:** ~10–11 рабочих часов в 8 фазах; машинное время: скачивание 4,6 ГБ ~10–15 мин, полный Spark-прогон по 72 файлам ~10–25 мин (оценка по 3,55 млн событий/сутки на JSON-парсинге; будет уточнена после фазы 2).

---

## 6. Риски и как закрываются

| Риск | Закрытие |
|---|---|
| Медленный/деградированный `data.gharchive.org` | D1: HF-зеркало GH Archive; в конфиге `source.base_url` — сменный |
| Мало событий (sparse) | D2 (72 файла), D3 (расширение списка), честная фиксация в `repo_event_counts` и `alerts.json` |
| Windows + Spark: запись Parquet без `HADOOP_HOME` | Явно задавать `HADOOP_HOME=C:\hadoop` и `PATH` в `spark_session.py`/README; проверено в фазе 0 |
| Python 3.14 + pyspark 4.0.1 | Проверено: чтение/SQL/collect/toPandas работают; избегаем Python-UDF, только Spark SQL/DataFrame API |
| Диск 74 ГБ | RAW 4,6 ГБ + временный shuffle в `data/_spark` (чистится); в `.gitignore` — data/raw, silver, gold, venv |
| Дубликаты `id` (12/сутки) | Дедуп в Silver + проверка 3 |
| Боты в акторах | `is_bot` в `dim_actor`, отдельная оговорка в отчёте |
| Метрики на 3-дневном окне | D5/D6 + явные caveats в `metrics_dictionary.json` и README (WoW→DoD, Release Cadence=0, Fork-to-PR — приближение) |
| Смешение «активность = качество» | Формулировки только описательные, без оценок «лучше/хуже» |

---

## 7. Что не делаем (анти-scope)

- Никаких внешних API-ключей и аккаунтов, включая BigQuery; никакого ClickHouse-коннектора в пайплайн (только справочная сверка вручную).
- Ни Airflow/Kafka, ни облачный кластер: только локальный Spark (`local`), как в спеке.
- Ни потокового/реального времени и 24/7-мониторинга.
- Ни выводов о «качестве» или «пользе» репозиториев по числу событий.
- Ни замеров ускорения Spark на 10 млн строк без оговорки о малом объёме (10.7).
- Ни других наборов репозиториев, кроме согласованных в D3.
- Никаких коммитов и изменений в репозитории до подтверждения плана и решений D1–D6.

---

## 8. Журнал решений

| # | Решение | Дата | Кто подтвердил |
|---|---|---|---|
| D1 | — | | |
| D2 | — | | |
| D3 | — | | |
| D4 | — | | |
| D5 | — | | |
| D6 | — | | |
| D7 | Единый `configs/pipeline_config.json` (D7=1) | 17.12.2026 | подтверждён |
| D8 | 14 репо спеки + 12 кандидатов = 26 (D8=1) | 17.12.2026 | подтверждён |
| D9 | Transform/Silver — только mapped (D9=1) | 17.12.2026 | подтверждён |
| D10 | 14 допустимых типов событий в конфиге (D10=1) | 17.12.2026 | подтверждён |
| D11 | Окно 2025-01-01…2025-02-04, 840 файлов (D11=1) | 17.12.2026 | подтверждён |
| D12 | Silver: партиции `event_month` (D12=1) | 17.12.2026 | подтверждён |
| D13 | Silver: dynamic overwrite затронутых месяцев, NOOP без изменений (D13=1) | 17.12.2026 | подтверждён |
| D14 | DWH §6 отдельными Parquet: fact_events + 5 dim_* в data/gold/dwh (D14=1) | 17.12.2026 | подтверждён |
| D15 | merge_days = datediff(merged_at, opened_at), PR без opened → null (D15=1) | 17.12.2026 | подтверждён |
| D16 | Сверки §10 в этом же этапе: reconcile.py + final_report.json (D16=1) | 17.12.2026 | подтверждён |
| D17 | CLI: --stage silver\|gold\|reconcile в src/main.py (D17=1) | 17.12.2026 | подтверждён |
| D18 | Графики — matplotlib (Agg), 4 PNG в reports/charts (heatmap/pareto/slope/funnel) | 18.12.2026 | принято |
| D19 | bi_report.html автономный: CSS inline, PNG base64, без CDN | 18.12.2026 | принято |
| D20 | Фильтры отчёта через reports/report_config.json (period, topic, repo) | 18.12.2026 | принято |
| D21 | Extract в DAG — проверка покрытия RAW манифестом без сети (скачивание — CLI src.extract) | 18.12.2026 | принято |
| D22 | Оркестратор: task_log.jsonl, run_summary.json, timings.csv, alerts.json; после FAIL Data Quality Gate остальное skipped | 18.12.2026 | принято |
| D23 | Документы 10.11 — статические md/json в docs/ + reports/project_readiness.json | 18.12.2026 | принято |
| D24 | Отчёт `--full` в src/main.py; `--stage <имя>` для одиночных стадий | 18.12.2026 | принято |
| D25 | Silver/CLEAN/fact_events расширены до 23 колонок: + `pr_created_at`, `issue_number`, `issue_created_at`, `review_state`; `pr_number` также у PullRequestReviewEvent/PullRequestReviewCommentEvent; `pr_mart.opened_at = COALESCE(min(pr_created_at), min(created_at события opened))` (7 199 строк, merged 2 162) | 18.12.2026 | принято |
| D26 | Отчёт по одному репозиторию `src/repo_report.py`: 9 крупных PNG (16×9″) + автономный HTML с пояснениями → `reports/repos/<owner__repo>/`; тема и окно — из конфига | 18.12.2026 | принято |
| D27 | Единый запуск `src/run_repo.py`: `owner/repo [--start --end] [--base-url]` → `download_missing_raw` (общий RAW, sha256-совпадение = skip) → `Orchestrator` (9 стадий) → `RepoReport`; результаты изолированы в `data/runs/<owner__repo>/` и `reports/runs/<owner__repo>/`; тема `other` для неизвестного репо; `max_rejected_ratio` 0,5 для среза | 18.12.2026 | принято |
| D28 | Актуализация документации (README, ARCHITECTURE, PROJECT_BRIEF, DATA_DICTIONARY, DATA_CONTRACT, ACCEPTANCE_CRITERIA, DEFENSE_PLAN) и новые промпты схем `docs/SCHEMA_PROMPT.md` (23 колонки, 7 199, run_repo, карта отчётов) | 18.12.2026 | принято |

---

## 9. Обновление 17.12.2026: фактическое сырьё и этап 2 (Transform + Data Quality Gate)

### 9.1. Состояние на начало этапа 2

- Extract готов: `src/extract.py`, `src/config.py`, CLI `python -m src.extract`, тесты (43 passed, 2 skipped).
- Фактическое сырьё в `data/raw`: **2025-01-01 … 2025-02-04**, 831 из 840 часовых файлов (нет
  часов 15–23 за 2025-02-04), 74 ГБ, **175,0 млн событий**, все с `data.gharchive.org`
  (оригинал, ~4,7 МБ/с, скачано за 4,7 ч). То есть фактические D1/D2: окно 35 суток
  (5 календарных недель), 840 файлов после докачки.
- Замер Spark 4.0.1 `local[12]` (учебный venv `d:\study\etl\study-etl\.venv`, Python 3.14):
  старт 42,8 с; чтение 24 файлов (.json.gz 2025-01-01, 3,91 млн строк, явная схема) + `count`
  = 19,5 с; фильтр по mapped = 17,7 с. Экстраполяция: полный проход по 840 файлам ≈ 10–12 мин;
  полный запуск этапа 2 ≈ 15–25 мин (один проход: read → filter → parse → запись).
  Поэтому этап 2 строится на **одном проходе** по raw: CLEAN/REJECTED пишутся сразу, метрики
  качества агрегируются в том же проходе (второй проход по 74 ГБ не делаем).
- В проектном `.venv` нет `pyspark` (в учебном venv есть pyspark 4.0.1, 467 МБ) → в этап 2
  добавить зависимость `pyspark==4.0.1` (PyPI медленный: 10–20 мин; при необходимости взять
  установленный пакет из учебного venv).
- Плотность целей по сэмплу января (2025-01-01 полностью + часы 0,6,12,18 за 2025-01-29):
  14 репо спеки дали ~185 событий, расширенный список — 2,8 тыс. Активны: pytorch/pytorch 694,
  ollama/ollama 449, tensorflow/tensorflow 341, vllm-project/vllm 258, ultralytics/ultralytics 239,
  comfyanonymous/ComfyUI 183, langchain-ai/langchain 126, huggingface/transformers 88,
  microsoft/onnxruntime 85, openai/whisper 57, opencv/opencv 48, huggingface/diffusers 46,
  keras-team/keras 32, scikit-learn/scikit-learn 31, CompVis/stable-diffusion 21, mlflow/mlflow 19;
  NVIDIA/TensorRT-LLM 8, huggingface/peft 3, ggml-org/llama.cpp 0.
- Конфиги `configs/repositories*.json` пока содержат `window` 2025-01-01…2026-12-01 — надо
  привести к фактическому окну (D11).

### 9.2. Этап 2: Transform (CLEAN/REJECTED) + Data Quality Gate — объём работ

1. `pyproject.toml`: `pyspark==4.0.1` (dev-зависимости без изменений).
2. `src/spark_session.py`: SparkSession `local[12]`, `HADOOP_HOME=C:\hadoop` (из окружения или
   подставляется), `spark.ui.enabled=false`, `spark.sql.shuffle.partitions=24`,
   `spark.driver.memory=8g`.
3. `src/transform.py` (Spark, один проход):
   - явная схема события (`id, type, created_at, actor{id,login}, repo{id,name}, org, payload`,
     payload — struct с `size, action, number, pull_request{merged, merged_at, created_at},
     issue{...}, release{tag_name}`; fallback на строку/parse_error — по §12 спеки);
   - фильтр по `topics_mapping` (repo.name trim+lower, без изменения регистра в данных);
   - REJECTED-правила §4.2: `parse_error`, `missing_required_field:<field>` (id, type,
     created_at, repo.name, actor.login), `invalid_timestamp` (не парсится или вне окна ±1 ч),
     `unknown_event_type`;
   - производные поля §4.2: `event_date, event_hour, event_month, payload_size, pr_action,
     pr_number, pr_merged, pr_merged_at, issue_action, release_tag, topic`;
   - запись: CLEAN — Parquet `data/clean/` с `partitionBy("event_date")`; REJECTED — JSONL
     `data/rejected/` с полем `reject_reason`;
   - `state/checkpoint.json`: по файлу `sha256` (из raw_manifest), `status` (`done`/`failed`/`noop`),
     `rows_clean`, `rows_rejected`, `processed_at`; повторный запуск — NOOP; имитация сбоя
     (`--simulate-failure <файл>`) — переобработка при следующем запуске.
4. `src/quality.py`: 6 проверок §4.3 → `reports/quality_log.json` (правило, значение, порог, статус)
   и `reports/alerts.json`: доля REJECTED ≤ 0,05 (FAIL), дубли `id` в CLEAN = 0 (до дедупа —
   фиксируем число), null-доля обязательных полей ≤ 0,01 (alert), `payload_size` без
   отрицательных и доля > 1000 ≤ 0,001 (warning), CLEAN count > 0 (FAIL), окно времени
   (warning/FAIL по конфигу).
5. `src/main.py` (пока `python -m src.main --stage transform|quality`; `--full` — в фазе 6).
6. Тесты (pytest, синтетические .json.gz): все 4 причины REJECTED, производные поля, topic,
   NOOP/повтор, FAIL-ветка Data Quality Gate; Spark-сессия — сессионной фикстурой (старт ~43 с,
   этап тестов ~1–2 мин).
7. Приёмка этапа: `python -m src.main --stage transform` по 840 файлам → `data/clean`
   (партиции 2025-01, 2025-02), `data/rejected`, checkpoint, `quality_log.json` без FAIL;
   доля REJECTED ≤ 5 %; CLEAN не пуст; повторный запуск — NOOP; тесты и ruff зелёные;
   полный прогон ≤ 25 мин.

### 9.3. Решения этапа 2 (к подтверждению)

| # | Вопрос | Варианты | Рекомендация |
|---|---|---|---|
| D7 | Конфиг пайплайна | **1)** единый `configs/pipeline_config.json` по §9 спеки (source, window, paths, partition_by, quality_thresholds, topics_mapping, sparse_threshold), extract-конфиги свести к нему; 2) отдельный `pipeline_config.json` + оставить `repositories*.json` (дублирование `topics_mapping`) | **1** |
| D8 (D3) | Список репозиториев на январь | **1)** 14 спеки + 12 кандидатов (всего 26): ml — `pytorch/pytorch`, `tensorflow/tensorflow`, `scikit-learn/scikit-learn`, `keras-team/keras`, `mlflow/mlflow`; transformers — `vllm-project/vllm`, `ollama/ollama`, `huggingface/peft`; cnn — `ultralytics/ultralytics`, `opencv/opencv`; diffusion — `comfyanonymous/ComfyUI`, `CompVis/stable-diffusion`; 2) строго 14 из спеки; 3) 14 + другой набор (указать) | **1** |
| D9 (D4) | Scope Transform/Silver | **1)** только `mapped`-события (фильтр в начале Transform; доля REJECTED и CLEAN — от mapped; общий объём потока — из `raw_manifest.rows_total`); 2) весь поток (175 млн строк) | **1** |
| D10 | Допустимые типы событий | **1)** список в конфиге из 14 стандартных типов (Push, PullRequest, Issues, IssueComment, PullRequestReview, PullRequestReviewComment, Watch, Fork, Create, Delete, Release, Public, Gollum, Member); прочее → `unknown_event_type`; 2) принимать любой тип (правило отключить) | **1** |
| D11 | Окно и 9 недостающих файлов | **1)** докачать 2025-02-04 h15–23 (~0,7 ГБ, 3–5 мин) и зафиксировать окно 2025-01-01T00:00Z…2025-02-05T00:00Z (840 файлов); 2) не докачивать, окно до 2025-02-04T15:00Z (831 файл) | **1** |


---

## 10. Обновление 18.12.2026: расширение Silver, отчёт по репозиторию, полный цикл `run_repo`, актуализация документов

### 10.1. Расширение схемы (D25)

- В CLEAN/Silver/fact_events добавлены 4 поля из payload: `pr_created_at` (`payload.pull_request.created_at`
  у PullRequestEvent/ReviewEvent/ReviewCommentEvent), `issue_number`, `issue_created_at`
  (`payload.issue.*` у IssuesEvent/IssueCommentEvent), `review_state` (`payload.review.state` у
  PullRequestReviewEvent); `pr_number` теперь берётся также у PullRequestReviewEvent и
  PullRequestReviewCommentEvent (`payload.pull_request.number`). Колонок 23 (было 19).
- `pr_mart`: `opened_at = COALESCE(min(pr_created_at), min(created_at события opened))` — `merge_days`
  считается и для PR, открытых до окна; строк 7 199 (было 6 870), `merged = true` 2 162, `merge_days`
  заполнен у 2 162.
- Перепрогон transform по 831 файлу RAW: 12:44:54 → 14:22:22 (97 мин), 150 007 clean / 110 rejected;
  `--full` 44 с (09:22:42Z → 09:23:26Z): quality PASS (WARN `payload_size_sane` 0,004911), silver 150 007,
  gold fact 150 007 / dim_event_type 13 / dim_repo 26 / dim_actor 34 680 (24 бота) / dim_date 831 /
  dim_topic 4 / daily 140 / repo 799 / topic 140 / actor 36 225 / pr_mart 7 199, reconcile passed 3/3;
  KPI/signature не изменились (dev pulse 26 097,0571; engagement 0,400488; breadth 231,1825).
- Урок: `SPARK_CORES=4` не ускоряет HDD-чтение (4,6 задачи/мин против ~7–12 на 12 ядрах); `time` в bash
  работает только первым словом команды — использовать `date "+%H:%M:%S"` до/после.

### 10.2. Отчёт по репозиторию (D26)

- `src/repo_report.py` (`RepoReport`, `load_repo`, `build_html`): фильтр Silver по `repo_name` без учёта
  регистра; 9 PNG 16×9″ (`01_activity`, `02_stars`, `03_pr_flow`, `04_pr_life`, `05_issue_sla`, `06_review`,
  `07_community`, `08_heatmap`, `09_anomaly`) + автономный HTML (PNG в base64, к каждому графику — пояснение
  с числами репозитория); CLI `python -m src.repo_report owner/repo`; выход
  `reports/repos/<owner__repo>/` (или `paths.repo_report`).
- Факты: `pytorch/pytorch` — 60 780 событий, 35 дней, `report.html` 1,17 МБ; `ollama/ollama` — 18 337
  событий, `report.html` 0,99 МБ. Тесты `tests/test_repo_report.py`: 2 passed.

### 10.3. Единый запуск по репозиторию и окну дат (D27)

- `src/run_repo.py`: `parse_repo` (owner/repo или https://github.com/owner/repo(.git), отклоняет профиль),
  `make_cfg` (deepcopy `pipeline_config`: окно, `topics_mapping = {repo: тема или other}`, пути в
  `data/runs/<slug>/…` и `reports/runs/<slug>/…`, `max_rejected_ratio = 0.5`), `RepoRun`
  (`download_missing_raw` → `Orchestrator` → `RepoReport`), CLI с `--start/--end/--base-url`.
- `src/extract.py`: `download_missing_raw(cfg)` — докачка часов окна в общий RAW с перепроверкой манифеста
  (sha256 совпал → skip без HTTP); `src/config.py`: `repo_slug`.
- Факт демо: `pytorch/pytorch --start 2025-01-01 --end 2025-01-02` — 48 файлов (skipped 48), transform 51,5 с
  (8 587 249 строк raw → 2 021 clean, 0 rejected), quality PASS, silver 2 021 (1 партиция), gold fact 2 021 /
  dim_event_type 10 / dim_repo 1 / dim_actor 214 / dim_date 47 / dim_topic 1 / daily 2 / repo 2 / topic 2 /
  actor_mart 214 / pr_mart 113, reconcile 3/3; KPI: dev pulse 11 016,5; engagement 0,36665; breadth 105,8882;
  momentum ml +506,6 %; отчёты — `reports/runs/pytorch__pytorch/bi_report.html` и
  `reports/runs/pytorch__pytorch/repo_report/report.html` (9 PNG). Первый прогон ~2 мин 15 с, повторный ~31 с
  (transform NOOP). Тесты `tests/test_run_repo.py`: 5 passed; всего 70 passed, 2 skipped.
- Тестовый аккаунт FelixTheCatW: в окне 2025-01-01…2025-02-04 (831 файл) и на HF-зеркале 2025-06-01…07
  (168 файлов) событий 0 — проверено сканом всех файлов. 19.12.2026 докачено окно 2026-12-01…16 (384 файла):
  декабрьский поток GH Archive 2026 деградирован (нет PushEvent/CreateEvent/DeleteEvent, ~5 тыс. событий/час) —
  у `study-etl` 1 событие (PR 15.12), quality FAIL по `rejected_ratio` (40 глобально битых ForkEvent); полноценный
  архив 2026 — апрель–июнь (`ai-diploma-konys_yl88` — 19 событий 12–29.04.2026, `infomath-study` — 14 событий
  7.06–2.07.2026).

### 10.4. 19.12.2026: полный прогон по pytorch, исправления и фиксация базового среза

- Докачаны 9 часов 2025-02-04 h15–23 (1,13 ГБ) и выполнен полный цикл
  `src.run_repo pytorch/pytorch --start 2025-01-01 --end 2025-02-04` на 840 файлах: `status ok`, 9 задач,
  62 331 событие (792 новых файла → +60 310 clean / 93 rejected; 48 файлов уже были в checkpoint), transform
  4 513 с (весь прогон 16:30:08 → 18:06:33), Data Quality Gate PASS (WARN `payload_size_sane`), `dim_actor` 2 484,
  `dim_date` 838, `daily/repo/topic_mart` 35/35/35, `actor_mart` 2 483, `pr_mart` 2 238, reconcile 3/3, KPI
  Pulse 21 853,6571 / Engagement 0,385282 / Breadth 39,8357; отчёты — `reports/runs/pytorch__pytorch/`.
- Исправления: `src/spark_session.py` добавляет `%HADOOP_HOME%\bin` в `PATH` (без этого запись Parquet на
  Windows падает `UnsatisfiedLinkError NativeIO$Windows.access0`); `src/quality.py` не падает на пустых суммах
  при отсутствии PushEvent; `src/run_repo.py` всегда перезаписывает `report_config.json` (неверный период в
  BI-отчёте после смены окна), не запускает RepoReport при неуспешном DAG и возвращает код 1.
- Базовый срез зафиксирован на 831 файле (150 007): проверочный `src.main --full` на 840 файлах дал 152 757
  и менял все числа в документации и 6 схемах-картинках, поэтому 9 докачанных файлов удалены из `data/raw` и
  манифеста, clean/silver/gold пересобраны обратно; после отката `--full` — `status ok`, 150 007 (47,5 с).
- Схемы-картинки (01–06) проверены и встроены в `README.md`, `ARCHITECTURE.md`, `DATA_DICTIONARY.md`,
  `PROJECT_BRIEF.md`, `DEFENSE_PLAN.md`, `SCHEMA_PROMPT.md`, `docs/schemes/README.md`; `01_star_dwh` сконвертирован
  из WebP в PNG, старый `docs/schema.png` удалён.
- Из базового Silver (150 007, окно 2025-01-01…2025-02-04) сгенерированы отчёты RepoReport по всем 26
  репозиториям в `reports/repos/<slug>/` (`report.html` + 9 PNG, 43 МБ, ~9 с на репозиторий) — обрати внимание:
  `src.main --full` отчёты по репозиториям не строит, это отдельный шаг `python -m src.repo_report owner/repo`
  (или полный цикл `src.run_repo`).

### 10.5. Документация (D28)

- Актуализированы: `README.md` (текущее состояние, 70 тестов, 7 199, 23 колонки, run_repo, отчёты),
  `docs/ARCHITECTURE.md` (23 колонки, поток run_repo, отчёты, ограничения источника),
  `docs/PROJECT_BRIEF.md`, `docs/DATA_DICTIONARY.md` (`pr_mart` 7 199, заполненность новых полей),
  `docs/DATA_CONTRACT.json` (новые поля raw, `pr_mart` 7 199, блок `tools`), `docs/ACCEPTANCE_CRITERIA.md`
  (критерии 6–7: отчёт по репозиторию и `run_repo`), `docs/DEFENSE_PLAN.md` (ответы на новые вопросы),
  `docs/SCHEMA_PROMPT.md` (переписан: 23 колонки, 7 199, промпты для генерации изображений — Nano Banana Pro /
    Gemini 3 Pro Image и аналоги: 6 листов 16:9 (звезда DWH, Gold-витрины, пайплайн, цикл по репозиторию, карта
    отчётов, обзор), правка одной репликой, советы, чек-лист; готовые картинки — `docs/schemes/01…06*.png`).
