# Схемы-изображения

Готовые листы 16:9, сгенерированы по промптам `docs/SCHEMA_PROMPT.md`
(Nano Banana Pro / Gemini 3 Pro Image, подписи на русском). Числа на листах — базовый прогон:
831 файл RAW, 150 007 событий, 35 суток, 26 репозиториев, 4 темы (окно 2025-01-01…2025-02-04).
`01_star_dwh.png` изначально был получен в WebP и сконвертирован в PNG.
На листах подпись «Quality Gate» / «Quality PASS» означает Data Quality Gate (6 проверок).

![01_star_dwh](01_star_dwh.png)
*01_star_dwh — звезда/снежинка DWH: `fact_events` (23 поля) + 5 измерений (промпт §1).*

![02_gold_marts](02_gold_marts.png)
*02_gold_marts — 5 Gold-витрин: ключи, строки, поля (промпт §2).*

![03_pipeline](03_pipeline.png)
*03_pipeline — пайплайн слоёв RAW → … → `bi_report.html`, оркестратор (промпт §3).*

![04_repo_flow](04_repo_flow.png)
*04_repo_flow — полный цикл по одному репозиторию `src.run_repo` (промпт §4).*

![05_reports_map](05_reports_map.png)
*05_reports_map — карта отчётов: BI-отчёт (4 PNG) и отчёт по репозиторию (9 PNG) (промпт §5).*

![06_overview](06_overview.png)
*06_overview — обзор проекта одним слайдом (промпт §6).*

## Соответствие фактам (сверено 19.12.2026)

- **01_star_dwh** — совпадает: 23 поля `fact_events`, 150 007 строк; `dim_actor` 34 680 (24 бота),
  `dim_date` 831, `dim_repo` 26, `dim_topic` 4, `dim_event_type` 13; заполненность `pr_number` 29 617,
  `pr_created_at` 29 617, `pr_merged_at` 2 311, `issue_number` 38 412, `issue_created_at` 38 412,
  `review_state` 10 777; 35 суток × 24 − 9 часов 2025-02-04 = 831.
- **02_gold_marts** — совпадает по строкам и мерам: `daily_mart` 140, `repo_mart` 799, `topic_mart` 140,
  `actor_mart` 36 225, `pr_mart` 7 199; `merged = true` 2 162, `merge_days` заполнен 2 162.
  Не отражено на листе: новое поле `repo_mart.topic` (broadcast join `dim_repo`) — добавить при перерисовке.
- **03_pipeline** — совпадает: 831 файл / 74 ГБ / 174 996 209 строк; REJECTED 110; CLEAN 150 007 (23 колонки);
  Data Quality Gate (на листе — Quality) 6 проверок, WARN `payload_size_sane` 0,004911; Silver 150 007 (2 партиции); DWH и витрины;
  Reconcile 150 007 / 913 397 / 26 репо / дублей 0; KPI; тайминги оркестратора (extract 0,03; transform 0,01;
  quality 9,91; silver 5,82; gold 17,07; reconcile 2,76; metrics 3,03; charts 3,55; report 1,81 с);
  `bi_report.html` ~220 КБ (фактически 219 822 Б). Единственное расхождение: на листе «CLEAN · 16 файлов» —
  в `data/clean/` фактически 13 parquet-файлов (`repartition(16, event_date)`, пустые партиции не пишутся).
- **04_repo_flow** — факты демо-прогона `pytorch/pytorch` за 2025-01-01…02 (48 файлов, 2 021 событие,
  1 010/день; звёзды 63 = 31,5/день, max 40; PR открыто 49, закрыто 26, merged 1, хвост 7→46; ревью 15 PR,
  медиана 0,6 ч, p90 22,6 ч, approved 45, commented 52; issues открыто 19, отвечено 9 (47 %), медиана 10,5 ч,
  p90 26,1 ч; 214 авторов, боты 44 %, пик Чт 19:00 UTC — 206 событий, выходные 0 %, max 1 735 = 1,7×)
  совпадают с фактом. Демо-папка `reports/runs/pytorch__pytorch/` позже перезаписана полным прогоном
  2025-01-01…2025-02-04 (62 331 событие). Оговорка «у FelixTheCatW 0 событий — тестировать нельзя» верна для
  окна 2025-01…02 и HF-зеркала 2025-06; полноценные события аккаунта есть в апреле–июне 2026 (см. README).
  «gharchive ~0,45 КБ/с» — состояние на момент генерации (19.12.2026 хост отдавал ~2 МБ/с).
- **05_reports_map** — совпадает: BI-отчёт 4 PNG + 9 графиков RepoReport, `bi_report.html` ~220 КБ,
  `metrics_dictionary.json` 13 метрик, поля Silver (29 617 / 38 412 / 10 777 / 2 311), 24 бота;
  пример `reports/repos/pytorch__pytorch` — 60 780 событий, 35 дней, 1,17 МБ; `ollama__ollama` — 18 337, 0,99 МБ.
  Пример «демо run_repo 2025-01-01…02 — 2 021 событие, 0,77 МБ» относится к первому демо-прогону; текущий
  `reports/runs/pytorch__pytorch/report.html` — полный прогон (62 331 событие, 1,17 МБ).
- **06_overview** — совпадает: 831 файл, 74 ГБ, 150 007, Data Quality Gate PASS (на листе — Quality PASS), DWH 150 007 + 5 измерений, Gold
  140 / 799 / 140 / 36 225 / 7 199, KPI 26 097,0571 / 0,400488 / 231,1825, Reconcile 3/3, 34 680 (24 бота),
  `dim_date` 831, 70 тестов / 2 skipped, стек (Python 3.14, pyspark 4.0.1, matplotlib, pytest, ruff).

При изменении данных/чисел: обновить `docs/SCHEMA_PROMPT.md` и перегенерировать нужные листы.
