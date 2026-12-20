# DEFENSE_PLAN — что отвечать на защите

## Соответствие пунктам 10.1–10.12

| Пункт | Где в проекте |
|---|---|
| 10.1 RAW → CLEAN/REJECTED (Transform: очистка, приведение типов, базовые признаки), причины отклонения, Data Quality Gate + журнал качества, факт—измерения, витрина, KPI + 2 графика, каталог артефактов | `src/transform.py`, `src/quality.py`, `src/dwh.py`, `src/marts.py`, `src/metrics.py`, `src/charts.py`, `reports/` |
| 10.2 pipeline_config, 6 дневных/часовых пакетов, checkpoint SHA-256, инкремент, NOOP, имитация сбоя, Silver без дублей | `configs/pipeline_config.json`, `src/checkpoint.py`, `src/extract.py`, `src/silver.py`, `--simulate-failure` |
| 10.3 Гранулярность «одно событие = запись», `fact_events`, `dim_*`, `daily_mart`, BI-отчёт | `src/dwh.py`, `src/marts.py`, `src/report.py`, `data/gold/dwh/` |
| 10.4 SparkSession local, read JSON/Parquet, schema, select/filter/withColumn, groupBy, join, temp view | `src/spark_session.py`, `src/transform.py`, `src/marts.py` |
| 10.5 temp view, WHERE, GROUP BY, JOIN, CTE, оконная RANK(), таблица + график | `src/marts.py` (SQL: `RANK()`, `MAX_BY`, `SUM(...) OVER`, CTE), `src/charts.py` |
| 10.6 Bronze/Silver/Gold, `partitionBy("event_month")`, overwrite vs append, инкремент месяца, чтение партиции, KPI | `src/silver.py`, `src/marts.py`, `src/metrics.py` |
| 10.7 lazy, `repartition()`, `cache()`/`unpersist()`, `coalesce()`, явный broadcast join `dim_repo` в `repo_mart`, замер перекоса по `type` (`skew_by_type.json`), `timings.csv`, оговорка о малом объёме; `explain()` не вызывается | `src/orchestrator.py` (`timings.csv`), README (оговорка), `src/transform.py` (`persist`/`unpersist`, `repartition`/`coalesce`), `src/repo_report.py` (`cache`/`unpersist`), `src/marts.py` (`BROADCAST(dr)`), `src/metrics.py` (`skew_by_type`) |
| 10.8 словарь метрик, 4 KPI, витрины daily/repo/topic, metrics_dictionary.json, dashboard_spec.json | `src/metrics.py`, `reports/metrics_dictionary.json`, `reports/dashboard_spec.json` |
| 10.9 report_config (период/тема/репозиторий), фильтры, KPI-карточки, PNG (фактически 4), drill-down, business_insights, bi_report.html | `src/report.py`, `reports/report_config.json`, `reports/business_insights.json`, `reports/bi_report.html` |
| 10.10 DAG Extract → Transform → Data Quality Gate → Report, context, task_log, alerts, run_summary, пропуск Report при FAIL | `src/orchestrator.py`, `reports/task_log.jsonl`, `reports/run_summary.json`, `reports/alerts.json` |
| 10.11 PROJECT_BRIEF, ARCHITECTURE, DATA_CONTRACT.json, baseline_kpi.json, ACCEPTANCE_CRITERIA.md, README, DEFENSE_PLAN, SCHEMA_PROMPT, plan (D1–D28), project_readiness.json | `docs/`, `reports/baseline_kpi.json`, `reports/project_readiness.json`, `README.md`; схемы-картинки — `docs/schemes/01…06*.png` (по SCHEMA_PROMPT, Nano Banana Pro) |
| 10.12 финальная сборка + 3 сверки | `reports/final_report.json` (3/3 passed) |
| Доп. отчёт по одному репозиторию (9 PNG + HTML с пояснениями) | `src/repo_report.py`, `tests/test_repo_report.py`, `reports/repos/` — 19.12.2026 отчёты по всем 26 репозиториям (`pytorch__pytorch` — 60 780 событий, 35 дней; `ollama__ollama` — 18 337) |
| Доп. полный цикл по репозиторию и датам | `src/run_repo.py` (`parse_repo`, `make_cfg`, `RepoRun`), `download_missing_raw` в `src/extract.py`, `repo_slug` в `src/config.py`, `tests/test_run_repo.py`; полный прогон — `reports/runs/pytorch__pytorch/` (62 331 событие, 2025-01-01…2025-02-04, 840 файлов RAW; демо 1–2.01 на 2 021 событие было первым и перезаписано) |

## Вероятные вопросы и ответы

**Почему data.gharchive.org, а не зеркало?** Оригинал указан в конфиге по требованию; на этапе
выбора источник пробовался (HF-зеркало только 2025-06), данные января 2025 в основном RAW уже были
скачаны. База URL — поле конфига, меняется без правок кода.

**Почему окно 35 суток, 831 из 840 файлов?** Хватает и будни, и выходные; 9 часов 2025-02-04
(h15–23) хост отдавал на ~1 КБ/с и рвал соединение (докачаны 19.12.2026 в полном прогоне run_repo
pytorch/pytorch на 840 файлах — 62 331 событие; в базовый срез не включены, файлы удалены из `data/raw`). Transform берёт пересечение окна с манифестом,
поэтому файлы не ломают прогон и подхватятся позже как pending.

**В чём NOOP и где доказательство?** Extractor: совпал sha256 → ни одного HTTP-запроса (тест на
локальном `ThreadingHTTPServer` считает запросы; 0). Transform: `checkpoint.json` + sha256 → 0 файлов,
`status: noop`. Silver: равенство множеств id (`exceptAll`) → `{'rows': 0, 'partitions': 0, 'status': 'noop'}`.

**Почему 110 отклонённых строк (REJECTED)?** Все — `unknown_event_type`: в потоке есть типы вне 14 разрешённых
(`CommitCommentEvent` чаще всего), 93 из 110 — pytorch/pytorch. Доля 0,000733 при пороге 0,05.

**Что означает WARN в Data Quality Gate?** Правило `payload_size_sane`: отрицательных 0, но доля
`payload_size > 1000` равна 0,0049 при пороге 0,001. Это предупреждение, не FAIL — данные остаются,
алерт уходит в `alerts.json`.

**Как считаются PR-метрики?** Из payload событий PullRequestEvent (`pr_action`, `pr_number`,
`pr_merged`, `pr_merged_at`), без join opened↔closed: merge_rate = closed&merged / opened в окне;
`pr_mart` (7 199 строк) строится по (repo_name, pr_number); opened_at = COALESCE(min(pr_created_at),
min(created_at события opened)), merge_days = datediff(merged_at, opened_at); после расширения Silver
до 23 колонок merge_days есть и у PR, открытых до окна (merged = true 2 162, merge_days заполнен у 2 162).

**Зачем 23 колонки вместо 19?** В CLEAN/Silver/fact_events добавлены `pr_created_at`
(`payload.pull_request.created_at`), `issue_number`, `issue_created_at` (`payload.issue.*`) и
`review_state` (`payload.review.state`); `pr_number` теперь берётся также у PullRequestReviewEvent /
PullRequestReviewCommentEvent. Без них нельзя посчитать merge_days для PR, открытых до окна, время
до первого ответа на issue и время до первого ревью (графики 04–06 отчёта по репозиторию). Схемы и
словарь обновлены: `docs/DATA_DICTIONARY.md`, `docs/DATA_CONTRACT.json`, `docs/SCHEMA_PROMPT.md`.

**Что делает `run_repo` и почему результаты изолированы?** `python -m src.run_repo owner/repo
[--start --end] [--base-url]`: `parse_repo` (owner/repo или URL) → `make_cfg` (окно, тема из
`topics_mapping` или `other`, пути `data/runs/<owner__repo>/…` и `reports/runs/<owner__repo>/…`,
`max_rejected_ratio` = 0,5 для малого среза) → `download_missing_raw` (общий `data/raw`, sha256
совпал → skip без HTTP) → тот же `Orchestrator` (9 стадий) → `RepoReport` (9 PNG + HTML).
Основной прогон не затрагивается. Демо: `pytorch/pytorch` 2025-01-01…2025-01-02 — 48 файлов
(skipped 48), transform 51,5 с (2 021 clean / 0 rejected), quality PASS, reconcile 3/3,
`reports/runs/pytorch__pytorch/{bi_report.html, repo_report/report.html}`; первый прогон ~2 мин 15 с,
повторный ~31 с.

**Почему демо `run_repo` не на аккаунте владельца (FelixTheCatW)?** В окне 2025-01-01…2025-02-04
(831 файл RAW) и на HF-зеркале 2025-06-01…07 (168 файлов) событий с логином/репозиториями аккаунта
0 — проверено сканом всех файлов. Его события есть в декабре 2026 (study-etl и др.), но
`data.gharchive.org` сейчас отдаёт ~0,45 КБ/с на соединение (8 соединений ~4,5 КБ/с), а
`storage.googleapis.com/gharchive` закрыт (403); ClickHouse play хранит события, но без `id`/`payload`.
Поэтому живой прогон сделан на `pytorch/pytorch`, а команда для аккаунта готова:
`uv run python -m src.run_repo FelixTheCatW/study-etl --start 2026-12-14 --end 2026-12-16`.

**Почему в BI-отчёте 4 графика, а в отчёте по репозиторию 9?** В BI — кросс-репозиторный срез
(все 26 репо, 4 темы): heatmap, Pareto, slope, воронка + KPI-карточки и таблицы. Отчёт по репозиторию
отвечает на вопросы о жизненном цикле одного репо: активность, звёзды и релизы, PR-поток, время до
merge, SLA ответа на issues, ревью, сообщество, heatmap, аномалии; у каждого графика — пояснение с
числами именно этого репозитория.

**Почему Topic Momentum — DoD?** В окне 35 дней недельная метрика была бы на 4 полных неделях,
но у нас переход месяцев и неполный последний день (9 часов докачаны 19.12.2026, базовые KPI не
пересчитывались); DoD зафиксирован решением D5 и описан в
`metrics_dictionary.json` (оговорка про 2025-02-04 без часов 15–23).

**Почему не MultiIndex/…? (Spark-специфика)** Только локальный Spark (`local[12]`), никаких облачных
кластеров/API-ключей по анти-scope. Python-воркеры pyspark 4.0.1 + Python 3.14 на Windows падают
(SIGHUP в pyspark/daemon.py) — весь пайплайн построен на JVM-операциях (DataFrame API, Spark SQL),
без createDataFrame/RDD/UDF; тестовые фикстуры — jsonl-файлы + `spark.read.schema`.

**Время: почему 89 минут на transform?** RAW 74 ГБ лежит на HDD (28 МБ/с последовательно, ~10 МБ/с на
12 параллельных gz-задачах). Перепрогон после расширения Silver до 23 колонок — 97 мин
(12:44:54 → 14:22:22, 831 файл → 150 007 clean / 110 rejected). Остальные стадии — секунды
(timings.csv актуального `--full`: quality 9,91 с, silver 5,82 с, gold 17,07 с, reconcile 2,76 с,
metrics 3,03 с, charts 3,55 с, report 1,81 с; весь прогон ~44 с). Двухдневный срез `run_repo` —
transform 51,5 с (48 файлов), повторный запуск ~31 с.

**Ограничение 10.7 (про малый объём).** 150 007 строк — на таких объёмах выигрыш от repartition /
broadcast / обработки skew не доказывается; в README и timings.csv это зафиксировано, `explain()`
доступен на любой стадии Spark. Приёмы 10.7 в коде: `persist()/unpersist()`, `repartition(16, event_date)`
и `coalesce(1)`, явный broadcast join `/*+ BROADCAST(dr) */` `repo_mart` с `dim_repo` (в плане
`BroadcastHashJoin`) и демонстрационный замер перекоса по `type` в `reports/skew_by_type.json`
(распределение, доли, `max/min`, `max/avg`; на базовом прогоне top — `IssueCommentEvent`, 21,68 %,
`max_to_avg` = 2,8185).

**Почему базовый прогон 150 007 на 831 файле, а отчёт по pytorch — 62 331 событие на 840?** Базовый срез
зафиксирован на 831 файле: под него написаны документация и схемы. Для полного прогона по репозиторию
19.12.2026 были докачаны 9 часов 2025-02-04 h15–23 (1,13 ГБ) — он отработал на 840 файлах (62 331 событие,
transform 4 513 с). После прогона 9 файлов удалены из `data/raw` и манифеста, чтобы `src.main --full`
воспроизводил базовые 150 007; при повторном `run_repo` с широким окном они докачаются автоматически.

## Схемы для слайдов

Готовые картинки 16:9 — `docs/schemes/` (промпты — `docs/SCHEMA_PROMPT.md`; числа — базовый прогон
831 файл / 150 007 событий; демо-числа `run_repo` на листах 04–05 — первый демо-прогон за 1–2.01.2025):

- `06_overview.png` — титульный слайд «обзор проекта»;
- `03_pipeline.png` — пайплайн слоёв и оркестратор (9 задач);
- `01_star_dwh.png` — звезда DWH: `fact_events` (23 поля) + 5 измерений;
- `02_gold_marts.png` — 5 Gold-витрин;
- `05_reports_map.png` — карта отчётов: BI (4 PNG) + отчёт по репозиторию (9 PNG);
- `04_repo_flow.png` — `src.run_repo`: докачка RAW → DAG → RepoReport.

![Пайплайн](schemes/03_pipeline.png)

![Карта отчётов](schemes/05_reports_map.png)

![Цикл по одному репозиторию](schemes/04_repo_flow.png)
