# ACCEPTANCE CRITERIA (5 критериев)

| # | Критерий | Как проверить | Факт 18.12.2026 |
|---|---|---|---|
| 1 | Пайплайн воспроизводим одним запуском: RAW → CLEAN → Quality → Silver → Gold → KPI → PNG → HTML → final_report | `uv run python -m src.main --full` | `{'status': 'ok', 'tasks': 9, ...}`, ~44 с; повторный запуск — стадии NOOP, числа те же |
| 2 | Слои и качество: CLEAN/REJECTED с причинами, Quality Gate с журналом, Silver без дублей, 3 сверки passed | `reports/quality_log.json`, `reports/final_report.json` | quality PASS (WARN `payload_size_sane` 0.0049 > 0.001), reconcile 3/3 passed: 150 007 / 913 397 / 26 репо / 0 дублей |
| 3 | Витрины и KPI: 5 Gold-витрин, 4 KPI-карточки, signature-метрики, словарь, baseline | `data/gold/*`, `reports/baseline_kpi.json`, `reports/metrics_dictionary.json` | daily 140, repo 799, topic 140, actor 36 225, pr 6 870; 13 записей в словаре; baseline записан |
| 4 | Отчёт: автономный `bi_report.html` (KPI-карточки + ≥2 PNG + таблицы + insights), фильтры topic/repo работают | открыть `reports/bi_report.html` без сети; поменять `reports/report_config.json` и запустить `--stage report` | 4 PNG (heatmap, pareto, slope, funnel) встроены base64; фильтр `topic=diffusion` → 3 события вместо 150 007 |
| 5 | Оркестрация и тесты: DAG с task_log/alerts/run_summary/timings, пропуск Report при FAIL Quality; pytest + ruff зелёные | `reports/task_log.jsonl`, `reports/run_summary.json`, `reports/timings.csv`; `uv run pytest -q`; `uv run ruff check src tests` | 60 passed, 2 skipped; ruff All checks passed; FAIL-ветка покрыта `test_dag_skips_report_after_quality_fail` |

Дополнительно (соответствие 10.1–10.12): `docs/DATA_DICTIONARY.md` (таблицы, поля, схема-звезда),
`docs/PROJECT_BRIEF.md`, `docs/ARCHITECTURE.md`,
`docs/DATA_CONTRACT.json`, `docs/DEFENSE_PLAN.md`, `README.md`, `reports/project_readiness.json`.
