# ACCEPTANCE CRITERIA (5 критериев)

| # | Критерий | Как проверить | Факт 18.12.2026 |
|---|---|---|---|
| 1 | Пайплайн воспроизводим одним запуском: RAW → Transform (CLEAN/REJECTED) → Data Quality Gate → Silver → Gold → KPI → PNG → HTML → final_report | `uv run python -m src.main --full` | `{'status': 'ok', 'tasks': 9, ...}`, 44 с (09:22:42Z → 09:23:26Z); повторный запуск — стадии NOOP, числа те же |
| 2 | Слои и качество: Transform (CLEAN/REJECTED с причиной отклонения), Data Quality Gate с журналом качества, Silver без дублей ID, 3 сверки passed | `reports/quality_log.json`, `reports/final_report.json` | quality PASS (WARN `payload_size_sane` 0.0049 > 0.001), reconcile 3/3 passed: 150 007 / 913 397 / 26 репо / 0 дублей |
| 3 | Витрины и KPI: 5 Gold-витрин, 4 KPI-карточки, signature-метрики, словарь, baseline | `data/gold/*`, `reports/baseline_kpi.json`, `reports/metrics_dictionary.json` | fact_events 150 007 (23 колонки); daily 140, repo 799, topic 140, actor 36 225, pr 7 199 (merged 2 162); 13 записей в словаре; baseline записан |
| 4 | Отчёт: автономный `bi_report.html` (KPI-карточки + ≥2 PNG + таблицы + insights), фильтры topic/repo работают | открыть `reports/bi_report.html` без сети; поменять `reports/report_config.json` и запустить `--stage report` | 4 PNG (heatmap, pareto, slope, funnel) встроены base64; фильтр `topic=diffusion` → 3 события вместо 150 007 |
| 5 | Оркестрация и тесты: DAG с task_log/alerts/run_summary/timings, пропуск Report при FAIL Data Quality Gate; pytest + ruff зелёные | `reports/task_log.jsonl`, `reports/run_summary.json`, `reports/timings.csv`; `uv run pytest -q`; `uv run ruff check src tests` | 70 passed, 2 skipped; ruff All checks passed; FAIL-ветка покрыта `test_dag_skips_report_after_quality_fail` |
| 6 | Отчёт по одному репозиторию: 9 крупных PNG + автономный HTML с пояснениями | `uv run python -m src.repo_report pytorch/pytorch` | `reports/repos/pytorch__pytorch/report.html` (1,17 МБ, 60 780 событий, 35 дней) + 9 PNG; `ollama__ollama` (18 337 событий); `tests/test_repo_report.py` 2 passed |
| 7 | Полный цикл по одному репозиторию и окну дат: докачка RAW → DAG → BI-отчёт и отчёт по репо | `uv run python -m src.run_repo pytorch/pytorch --start 2025-01-01 --end 2025-01-02` | 48 файлов (skipped 48), transform 51,5 с → 2 021 clean / 0 rejected, quality PASS, gold fact 2 021 / dim_actor 214 / pr_mart 113, reconcile 3/3 passed, `reports/runs/pytorch__pytorch/{bi_report.html, repo_report/report.html, 9 PNG}`; повтор ~31 с; `tests/test_run_repo.py` 5 passed |

Дополнительно (соответствие 10.1–10.12): `docs/DATA_DICTIONARY.md` (таблицы, поля, схема-звезда),
`docs/PROJECT_BRIEF.md`, `docs/ARCHITECTURE.md`, `docs/DATA_CONTRACT.json`, `docs/DEFENSE_PLAN.md`,
`docs/SCHEMA_PROMPT.md` (промпты для схем), `docs/plan.md` (решения D1–D28), `README.md`,
`reports/project_readiness.json`.
