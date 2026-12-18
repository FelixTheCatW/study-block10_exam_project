# DEFENSE_PLAN — что отвечать на защите

## Соответствие пунктам 10.1–10.12

| Пункт | Где в проекте |
|---|---|
| 10.1 RAW → CLEAN/REJECTED, причины отказов, Quality Gate + журнал, факт—измерения, витрина, KPI + 2 графика, каталог артефактов | `src/transform.py`, `src/quality.py`, `src/dwh.py`, `src/marts.py`, `src/metrics.py`, `src/charts.py`, `reports/` |
| 10.2 pipeline_config, 6 дневных/часовых пакетов, checkpoint SHA-256, инкремент, NOOP, имитация сбоя, Silver без дублей | `configs/pipeline_config.json`, `src/checkpoint.py`, `src/extract.py`, `src/silver.py`, `--simulate-failure` |
| 10.3 Гранулярность «одно событие = запись», `fact_events`, `dim_*`, `daily_mart`, BI-отчёт | `src/dwh.py`, `src/marts.py`, `src/report.py`, `data/gold/dwh/` |
| 10.4 SparkSession local, read JSON/Parquet, schema, select/filter/withColumn, groupBy, join, temp view | `src/spark_session.py`, `src/transform.py`, `src/marts.py` |
| 10.5 temp view, WHERE, GROUP BY, JOIN, CTE, оконная RANK(), таблица + график | `src/marts.py` (SQL: `RANK()`, `MAX_BY`, `SUM(...) OVER`, CTE), `src/charts.py` |
| 10.6 Bronze/Silver/Gold, `partitionBy("event_month")`, overwrite vs append, инкремент месяца, чтение партиции, KPI | `src/silver.py`, `src/marts.py`, `src/metrics.py` |
| 10.7 lazy, explain(), repartition(), cache()/unpersist(), broadcast, skew, timings.csv, оговорка о малом объёме | `src/orchestrator.py` (`timings.csv`), README (оговорка), `src/transform.py` (`persist`/`unpersist`) |
| 10.8 словарь метрик, 4 KPI, витрины daily/repo/topic, metrics_dictionary.json, dashboard_spec.json | `src/metrics.py`, `reports/metrics_dictionary.json`, `reports/dashboard_spec.json` |
| 10.9 report_config (период/тема/репозиторий), фильтры, KPI-карточки, 2 PNG, drill-down, business_insights, bi_report.html | `src/report.py`, `reports/report_config.json`, `reports/business_insights.json`, `reports/bi_report.html` |
| 10.10 DAG Extract → Transform → Quality → Report, context, task_log, alerts, run_summary, пропуск Report при FAIL | `src/orchestrator.py`, `reports/task_log.jsonl`, `reports/run_summary.json`, `reports/alerts.json` |
| 10.11 PROJECT_BRIEF, ARCHITECTURE, DATA_CONTRACT.json, baseline_kpi.json, ACCEPTANCE_CRITERIA.md, README, DEFENSE_PLAN, project_readiness.json | `docs/`, `reports/baseline_kpi.json`, `reports/project_readiness.json`, `README.md` |
| 10.12 финальная сборка + 3 сверки | `reports/final_report.json` (3/3 passed) |

## Вероятные вопросы и ответы

**Почему data.gharchive.org, а не зеркало?** Оригинал указан в конфиге по требованию; на этапе
выбора источник пробовался (HF-зеркало только 2025-06), данные января 2025 в основном RAW уже были
скачаны. База URL — поле конфига, меняется без правок кода.

**Почему окно 35 суток, 831 из 840 файлов?** Хватает и будни, и выходные; 9 часов 2025-02-04
(h15–23) хост отдавал на ~1 КБ/с и рвал соединение. Transform берёт пересечение окна с манифестом,
поэтому файлы не ломают прогон и подхватятся позже как pending.

**В чём NOOP и где доказательство?** Extractor: совпал sha256 → ни одного HTTP-запроса (тест на
локальном `ThreadingHTTPServer` считает запросы; 0). Transform: `checkpoint.json` + sha256 → 0 файлов,
`status: noop`. Silver: равенство множеств id (`exceptAll`) → `{'rows': 0, 'partitions': 0, 'status': 'noop'}`.

**Почему 110 отказов?** Все — `unknown_event_type`: в потоке есть типы вне 14 разрешённых
(`CommitCommentEvent` чаще всего), 93 из 110 — pytorch/pytorch. Доля 0,000733 при пороге 0,05.

**Что означает WARN в Quality Gate?** Правило `payload_size_sane`: отрицательных 0, но доля
`payload_size > 1000` равна 0,0049 при пороге 0,001. Это предупреждение, не FAIL — данные остаются,
алерт уходит в `alerts.json`.

**Как считаются PR-метрики?** Из payload событий PullRequestEvent (`pr_action`, `pr_number`,
`pr_merged`, `pr_merged_at`), без join opened↔closed: merge_rate = closed&merged / opened в окне;
`pr_mart` строится по (repo_name, pr_number); merge_days = datediff(merged_at, opened_at);
PR без opened в окне → merge_days null, merged=true.

**Почему Topic Momentum — DoD?** В окне 35 дней недельная метрика была бы на 4 полных неделях,
но у нас переход месяцев и неполный последний день; DoD зафиксирован решением D5 и описан в
`metrics_dictionary.json` (оговорка про 2025-02-04 без часов 15–23).

**Почему не MultiIndex/…? (Spark-специфика)** Только локальный Spark (`local[12]`), никаких облачных
кластеров/API-ключей по анти-scope. Python-воркеры pyspark 4.0.1 + Python 3.14 на Windows падают
(SIGHUP в pyspark/daemon.py) — весь пайплайн построен на JVM-операциях (DataFrame API, Spark SQL),
без createDataFrame/RDD/UDF; тестовые фикстуры — jsonl-файлы + `spark.read.schema`.

**Время: почему 89 минут на transform?** RAW 74 ГБ лежит на HDD (28 МБ/с последовательно, ~10 МБ/с на
12 параллельных gz-задачах). Остальные стадии — секунды (timings.csv: quality 7 с, silver 3,7 с,
gold 14,3 с, reconcile 2,6 с, metrics 2,6 с, charts 2,6 с, report 1,4 с).

**Ограничение 10.7 (про малый объём).** 150 007 строк — на таких объёмах выигрыш от repartition /
broadcast / обработки skew не доказывается; в README и timings.csv это зафиксировано, `explain()`
доступен на любой стадии Spark.
