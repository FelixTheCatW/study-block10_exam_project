# SCHEMA_PROMPT — промпты для рисования схем (изображения, Nano Banana Pro и аналоги)

Промпты ниже — **для генерации картинок** (PNG/JPG): Nano Banana Pro (Gemini 3 Pro Image) / Nano Banana
(Gemini 2.5 Flash Image), а также GPT-image, Ideogram 3, Recraft, Flux.1. Каждый промпт самодостаточный:
данные (числа, поля, подписи) уже внутри — копируй целиком в «Создать изображение» и сохраняй результат.

Актуально на 19.12.2026: 23 колонки Silver/fact_events, `pr_mart` 7 199 строк (merged 2 162),
тесты 70 passed / 2 skipped, есть `src/repo_report.py` (отчёт по репозиторию, 9 графиков) и
`src/run_repo.py` (полный цикл по репозиторию и окну дат). Готовые листы уже лежат в `docs/schemes/`
(01–06; `01_star_dwh` был получен в WebP и сконвертирован в PNG).

Одно большое изображение со всеми 23 полями, 5 измерениями, 5 витринами и пайплайном получится
нечитаемым — поэтому **6 листов 16:9**:

| Файл (сохранить в `docs/schemes/`) | Что на картинке | Промпт | Настройки (Nano Banana) |
|---|---|---|---|
| `01_star_dwh.png` | звезда/снежинка DWH: fact_events (23 поля) + 5 измерений | §1 | 16:9, 4K, Pro (лучше держит кириллицу) |
| `02_gold_marts.png` | 5 Gold-витрин: ключи, строки, поля | §2 | 16:9, 4K, Pro |
| `03_pipeline.png` | пайплайн слоёв RAW → … → отчёт, оркестратор | §3 | 16:9, 4K, Pro |
| `04_repo_flow.png` | полный цикл по одному репозиторию (`src.run_repo.py`) | §4 | 16:9, 4K, Pro |
| `05_reports_map.png` | карта отчётов: BI (4 PNG) и отчёт по репозиторию (9 PNG) | §5 | 16:9, 4K, Pro |
| `06_overview.png` | обзор проекта одним слайдом (для титульного слайда защиты) | §6 | 16:9, 2K–4K, любая модель |

Как пользоваться:

1. Nano Banana Pro — в приложении Gemini выбери «Создать изображение» (в модели Gemini 3 Pro Image);
   в Google AI Studio — модель `gemini-3-pro-image-preview`; в API — `gemini-3-pro-image-preview`
   (Nano Banana — `gemini-2.5-flash-image`). Формат — 16:9, размер — 2K или 4K.
2. Вставь промпт нужного листа целиком, одним сообщением. Промпты написаны по-русски и уже содержат
   все подписи и числа — подписи в кавычках модель должна повторить дословно.
3. Если модель исказила слово/число — не перегенерируй всё, а отправь следующее сообщение в тот же
   диалог (Nano Banana умеет точечно редактировать): шаблон и примеры — в разделе «Правка одной репликой».
4. Сохрани PNG/JPG в `docs/schemes/` под именами из таблицы. Листы уже получены и лежат там —
   перегенерировать нужно только при изменении данных/чисел. Старый `docs/schema.png` (19 колонок,
   `pr_mart` 6 870) удалён.

Общие требования (уже включены в каждый промпт, но если правишь промпт — не убирай):
- светлый фон `#F7F8FA`, плоская современная техническая инфографика, скругления 12 px, тонкие тени,
  без градиентов, 3D, фотографий, логотипов, водяных знаков и лишнего текста;
- подписи на русском (кириллица), имена таблиц/полей/файлов — латиница моноширинным шрифтом;
- шрифт достаточно крупный, чтобы читать на 16:9 на экране и на печати A3; текст не обрезан,
  надписи не пересекаются, линий «в никуда» нет; ничего не придумывать сверх задания.

---

## 1. Лист 01 — звезда DWH (`01_star_dwh.png`)

Готовый лист:

![01_star_dwh](schemes/01_star_dwh.png)

Промпт (копировать целиком):

```
Сделай одну картинку-инфографику 16:9, высокое разрешение (4K), светлый фон #F7F8FA, плоский
современный технический стиль, скругления 12 px, тонкие тени, без градиентов, 3D, фото, логотипов
и водяных знаков. Все подписи — на русском (кириллица), имена таблиц и полей — латиницей моноширинным
шрифтом. Повтори текст и числа ДОСЛОВНО как в задании, ничего не переводи и не выдумывай, не добавляй
лишних слов; текст крупный, не обрезан, ничего не пересекается.

ЗАГОЛОВОК сверху слева: «GH Archive ETL/BI — модель данных DWH (звезда с веткой снежинки)».
ПОДЗАГОЛОВОК: «окно 2025-01-01…2025-02-04 · 35 дней · 26 репозиториев · 4 темы · 150 007 событий».

В ЦЕНТРЕ — большая белая карточка с зелёной шапкой (#2F9E44): «fact_events · 150 007 строк · 23 колонки».
Внутри карточки два столбца полей (12 слева, 11 справа). Каждая строка: бейдж PK (золотой ключ) или
FK (синяя стрелка-цепочка), имя поля моноширинным полужирным, серым мелким тип, под ним мелкое
русское описание. Поля слева:
  id — string — PK — ID события GH Archive
  type — string — FK → dim_event_type.type — тип события
  created_at — timestamp — время события UTC
  event_date — date — дата события
  event_hour — int — час 0–23
  event_month — string — месяц партиции yyyy-MM
  actor_id — bigint — FK → dim_actor.actor_id — ID пользователя
  actor_login — string — логин пользователя
  repo_id — bigint — FK → dim_repo.repo_id — ID репозитория
  repo_name — string — owner/repo
  org_login — string — организация (nullable)
  topic — string — FK → dim_topic.topic — тема: ml / transformers / cnn / diffusion
Поля справа:
  payload_size — bigint — число коммитов PushEvent
  pr_action — string — opened / closed / reopened
  pr_number — bigint — номер PR (29 617 строк)
  pr_merged — boolean — признак merge
  pr_merged_at — timestamp — время merge (2 311)
  pr_created_at — timestamp — время создания PR (29 617)
  issue_action — string — opened / closed / reopened issues
  issue_number — bigint — номер issue (38 412)
  issue_created_at — timestamp — время создания issue (38 412)
  release_tag — string — тег релиза
  review_state — string — исход ревью (10 777)

ВОКРУГ факта — пять белых карточек с синими шапками (#4C6FFF), соединённых с фактом тонкими
ортогональными линиями со стрелками к бейджам PK; на линиях подписи ключей:
  сверху: «dim_event_type · 13 строк» — type string PK; category string (push / pr / issue / watch / fork / release / other). Подпись линии: «type».
  слева: «dim_actor · 34 680 строк» — actor_id bigint PK; actor_login string; is_bot boolean (24 бота). Подпись линии: «actor_id».
  справа: «dim_repo · 26 строк» — repo_id bigint PK; repo_name string; topic string FK → dim_topic.topic. Подпись линии: «repo_id».
  снизу слева: «dim_date · 831 строка» — event_date date PK*; hour int PK* (0–23); day_of_week int; month int. Составной ключ (event_date, hour). Подпись линии: «event_date + event_hour».
  от dim_repo вправо-вниз пунктирная ветка снежинки: «dim_topic · 4 строки» — topic string PK (cnn, diffusion, ml, transformers). Подпись линии: «topic».
На каждой линии у факта или измерения маленькая серая пометка «N:1».

ЛЕГЕНДА снизу слева (маленькие иконки): PK — золотой ключ; FK — синяя цепочка; N:1; «Parquet».

СНОСКИ мелким шрифтом внизу (четыре строки, слева направо или в две колонки):
  «topic дублируется в факте для денормализации»
  «dim_date: 35 суток × 24 = 840 − 9 часов 2025-02-04 (h15–23) = 831»
  «payload-поля заполнены только у своих типов событий, иначе null»
  «is_bot = логин заканчивается на [bot] или -bot»
```

Вариант «лайт» (если Nano Banana путает мелкие описания): замени карточку факта на две колонки без
русских описаний — только имя поля, тип и бейдж (23 строки), а описания оставь только у полей
`pr_number`, `pr_created_at`, `issue_number`, `issue_created_at`, `review_state`, `payload_size`.

---

## 2. Лист 02 — Gold-витрины (`02_gold_marts.png`)

Готовый лист:

![02_gold_marts](schemes/02_gold_marts.png)

Промпт (копировать целиком):

```
Сделай одну картинку-инфографику 16:9, высокое разрешение (4K), светлый фон #F7F8FA, плоский
современный технический стиль, скругления 12 px, тонкие тени, без градиентов, 3D, фото, логотипов
и водяных знаков. Все подписи — на русском (кириллица), имена таблиц, полей и метрик — латиницей
моноширинным шрифтом. Повтори текст и числа ДОСЛОВНО, ничего не выдумывай и не добавляй лишних слов;
текст крупный, не обрезан, ничего не пересекается.

ЗАГОЛОВОК: «GH Archive ETL/BI — Gold-витрины (агрегаты над fact_events)».
ПОДЗАГОЛОВОК: «5 витрин · Parquet · окно 2025-01-01…2025-02-04 · 150 007 событий».

Сверху узкая зелёная карточка (#2F9E44): «fact_events · 150 007 строк · 23 колонки».
От неё тонкие стрелки вниз к пяти белым карточкам с оранжевыми шапками (#F08C00), расположенным
в один ряд (слегка ступенчато, чтобы все поместились). В каждой карточке: имя витрины, число строк,
ключ (гранулярность), список полей через запятую (один столбец, моноширинно, с короткими типами).

Карточка 1: «daily_mart · 140 строк · ключ (event_date, topic)»
  event_date date, topic string, total_events bigint, push_events bigint, pr_events bigint,
  issue_events bigint, watch_events bigint, fork_events bigint, distinct_repos bigint,
  distinct_actors bigint, commits_sum bigint
Карточка 2: «repo_mart · 799 строк · ключ (repo_name, event_date)»
  repo_name string, event_date date, topic string (broadcast join dim_repo), total_events bigint,
  noise_ratio double, discussion_ratio double, pr_opened bigint, pr_merged bigint, merge_rate double,
  avg_commit_size double, watch_events bigint, fork_events bigint, distinct_actors bigint
Карточка 3: «topic_mart · 140 строк · ключ (topic, event_date)»
  event_date date, topic string, total_events bigint, topic_share double, top_repo string,
  distinct_repos bigint, distinct_actors bigint, commits_sum bigint
Карточка 4: «actor_mart · 36 225 строк · ключ (actor_login, topic)»
  actor_login string, topic string, total_events bigint, push_events bigint, pr_events bigint,
  issue_events bigint, rank_in_topic int
Карточка 5 (выделить чуть шире, с подложкой-пояснением): «pr_mart · 7 199 строк · ключ (repo_name, pr_number)»
  repo_name string, pr_number bigint, topic string, opened_at timestamp, merged_at timestamp,
  merged boolean, merge_days int
  Под ней мелко: «merged = true 2 162 · merge_days заполнен 2 162» и «opened_at = COALESCE(min(pr_created_at), min(created_at события opened))».

ВНИЗУ лента-справка в серой рамке, четыре короткие строки (читать легко):
  «push_events = type PushEvent · pr_events = PullRequest* · issue_events = Issues / IssueComment»
  «commits_sum = sum(payload_size) по PushEvent, 0 если пусто · merge_rate = pr_merged / pr_opened»
  «noise_ratio = push / total · discussion_ratio = (issues + review) / total»
  «topic_share — доля темы за день (оконная) · top_repo — самый активный репозиторий темы за день»
```

---

## 3. Лист 03 — пайплайн слоёв (`03_pipeline.png`)

Готовый лист:

![03_pipeline](schemes/03_pipeline.png)

Промпт (копировать целиком):

```
Сделай одну картинку-инфографику 16:9, высокое разрешение (4K), светлый фон #F7F8FA, плоский
современный технический стиль, скругления 12 px, тонкие тени, без градиентов, 3D, фото, логотипов
и водяных знаков. Подписи на русском, имена таблиц, файлов и стадий — латиницей моноширинным шрифтом.
Текст и числа ДОСЛОВНО, ничего не выдумывай; шрифт крупный и читаемый, элементы не пересекаются.

ЗАГОЛОВОК: «GH Archive ETL/BI — пайплайн данных (RAW → … → отчёт)».
ПОДЗАГОЛОВОК: «окно 2025-01-01…2025-02-04 · 35 дней · 150 007 событий · 26 репозиториев · 4 темы».

Основной поток — вертикальный конвейер из карточек с цветными шапками, соединённых толстыми стрелками
сверху вниз, слева подписи форматов/операций, справа — объёмы:
 1. Серая карточка с облаком: «Источник: data.gharchive.org» — «часовые файлы YYYY-MM-DD-H.json.gz · 840 часов окна · 26 репо / 4 темы». Подпись на стрелке: «HTTP GET · sha256 · NOOP при совпадении (0 HTTP)».
 2. Серо-синяя (#8D99AE): «RAW · data/raw/YYYY-MM-DD/H.json.gz + raw_manifest.json» — «831 файл · 74 ГБ · 174 996 209 строк»; мелкая пометка «9 часов 2025-02-04 (h15–23) не скачаны (throttling), подхватятся как pending».
 3. От RAW развилка вниз-влево в красную карточку (#E63946): «REJECTED · JSONL · 110 строк» — «причина отклонения: unknown_event_type (все 110)» и вниз в зелёную (#2F9E44): «CLEAN · Parquet · 16 файлов · 150 007 строк · 23 колонки». Подпись развилки: «transform: parse JSON · scope = mapped · reject_expr».
 4. Янтарная карточка (#FFB703): «Data Quality Gate · 6 проверок» — «rejected_ratio ≤ 0,05 · duplicate_ids = 0 · null_ratio ≤ 0,01 · payload_size_sane · clean_not_empty · time_window» → «PASS · журнал качества quality_log.json» и мелкая строка «WARN payload_size_sane = 0,004911 (порог 0,001)». Красная пунктирная стрелка вправо к маленькой карточке «STOP: report skipped» с подписью «при FAIL».
 5. Синяя карточка (#4C6FFF): «SILVER · data/silver/event_month=YYYY-MM» — «партиции 2025-01, 2025-02 · 150 007 строк · 23 колонки · дублей id 0»; подпись «row_number() over (partition by id order by created_at) = 1 · dynamic overwrite».
 6. Фиолетовая карточка (#7048E8): «DWH · data/gold/dwh» — «fact_events 150 007 (23 колонки) · dim_event_type 13 · dim_repo 26 · dim_actor 34 680 (24 бота) · dim_date 831 · dim_topic 4».
 7. Оранжевая карточка (#F08C00): «GOLD · 5 витрин» — «daily_mart 140 · repo_mart 799 · topic_mart 140 · actor_mart 36 225 · pr_mart 7 199»; подпись «Spark SQL по temp view silver».
 8. Бирюзовая карточка: «Reconcile · 3 сверки» — «count 150 007 = CLEAN = Silver = витрины · commits_sum 913 397 · 26 репо = dim_repo, дублей id 0» → «final_report.json · 3/3 passed».
 9. Зелёная карточка (#37B24D): «KPI» — 4 карточки: «Development Pulse 26 097,0571 коммитов/день», «Community Engagement 0,400488», «Contributor Breadth 231,1825», «Topic Momentum DoD: cnn +5,35 % · diffusion −37,46 % · ml −35,91 % · transformers −32,13 %»; мелко «+ 9 signature-метрик: noise 0,147946 · discussion 0,327911 · merge rate 0,413269 · merge velocity 1 дн. · commit size 41,157 · star velocity 840,69/день · fork→PR 1,330478 · топ-10 0,359563 · релизы 27 / 1».
 10. Фиолетовая карточка: «Charts · 4 PNG (matplotlib, Agg)» — «heatmap «день недели × час» · Pareto топ-20 акторов · slope долей тем по дням · воронка Watch → Fork → PR opened → PR merged».
 11. Бирюзовая карточка: «Report · bi_report.html» — «автономный: CSS inline, 4 PNG в base64, без CDN, ~220 КБ · dashboard_spec.json · business_insights.json · report_config.json · charts/».

СПРАВА от конвейера — высокая пунктирная серая рамка «Оркестратор (--full · 9 задач · ~44 с)» со списком:
  «extract 0,03 с · transform 0,01 с (NOOP) · quality 9,91 с · silver 5,82 с · gold 17,07 с · reconcile 2,76 с · metrics 3,03 с · charts 3,55 с · report 1,81 с»
  и мелко: «task_log.jsonl · run_summary.json · timings.csv · alerts.json · state/checkpoint.json».

ПОД конвейером — маленькая пунктирная ветка «дополнительные инструменты» из двух карточек:
  «RepoReport (src/repo_report.py): 9 PNG + report.html → reports/repos/<owner__repo>/»
  «run_repo (src/run_repo.py): repo + --start --end → download_missing_raw → 9 стадий DAG → RepoReport → reports/runs/<owner__repo>/».

Легенда цветов внизу слева: Источник, RAW, REJECTED, CLEAN, Quality, SILVER, DWH, GOLD, Reconcile, KPI, Charts, Report.
```

---

## 4. Лист 04 — полный цикл по одному репозиторию (`04_repo_flow.png`)

Готовый лист:

![04_repo_flow](schemes/04_repo_flow.png)

Промпт (копировать целиком):

```
Сделай одну картинку-инфографику 16:9, высокое разрешение (4K), светлый фон #F7F8FA, плоский
современный технический стиль, скругления 12 px, тонкие тени, без градиентов, 3D, фото, логотипов
и водяных знаков. Подписи на русском, имена функций, файлов и путей — латиницей моноширинным шрифтом.
Текст и числа ДОСЛОВНО, ничего не выдумывай; шрифт крупный, элементы не пересекаются.

ЗАГОЛОВОК: «GH Archive ETL/BI — полный цикл по одному репозиторию (src.run_repo.py)».
ПОДЗАГОЛОВОК: «uv run python -m src.run_repo owner/repo [--start YYYY-MM-DD --end YYYY-MM-DD] [--base-url URL]».

ЧЕТЫРЕ ЗОНЫ СЛЕВА НАПРАВО, каждая — колонка с цветной шапкой и стрелками между зонами:

ЗОНА 1 «ВХОД» (серая шапка #6C757D):
  карточка «CLI»: «repo — owner/repo или https://github.com/owner/repo(.git); без --start/--end берётся source.window из configs/pipeline_config.json; можно задать одну границу»;
  карточка «parse_repo»: «owner/repo | URL → owner/repo»; мелко «профиль без репозитория или мусор → SystemExit»;
  карточка «make_cfg» (синяя шапка #4C6FFF): «окно = --start/--end · topics_mapping = {repo: тема} (из конфига или other) · max_rejected_ratio = 0.5»; пути: «data/runs/<owner__repo>/{clean,rejected,silver,gold,state}» и «reports/runs/<owner__repo>/».

ЗОНА 2 «ДОКАЧКА RAW» (серо-синяя шапка #8D99AE):
  карточка «download_missing_raw(cfg) · общий data/raw»: две ветки-развилки «файл есть и sha256 совпал → skip (0 HTTP)» и «нет / sha256 другой → HTTP GET по source.base_url или --base-url, запись data/raw/YYYY-MM-DD/H.json.gz, обновление raw_manifest.json». Мелкая подпись «даты, уже лежащие в data/raw, сеть не трогают».

ЗОНА 3 «ВЫПОЛНЕНИЕ» (фиолетовая шапка #7048E8):
  карточка «Orchestrator · 9 стадий» с девятью мелкими чипами в ряд: «extract-check → transform → quality → silver → gold → reconcile → metrics → charts → report»; мелко «quality PASS/WARN · при FAIL Data Quality Gate дальнейшие задачи skipped, bi_report.html не создаётся»;
  карточка «RepoReport (src/repo_report.py)» (оранжевая шапка #F08C00): «фильтр Silver по repo_name без учёта регистра → 9 графиков → report.html + 01_activity … 09_anomaly.png».

ЗОНА 4 «РЕЗУЛЬТАТ» (бирюзовая шапка #1098AD) — дерево каталогов моноширинным шрифтом:
  data/raw/ — ОБЩИЙ для всех прогонов (часовые .json.gz + raw_manifest.json)
  data/runs/<owner__repo>/ — clean/ rejected/ silver/ gold/ state/
  reports/runs/<owner__repo>/ — quality_log.json · alerts.json · final_report.json · baseline_kpi.json ·
    metrics_dictionary.json · dashboard_spec.json · business_insights.json · report_config.json ·
    task_log.jsonl · run_summary.json · timings.csv · bi_report.html ·
    charts/{heatmap,pareto,slope,funnel}.png ·
    repo_report/{report.html, 01_activity.png … 09_anomaly.png}

НИЖНЯЯ ЗЕЛЁНАЯ ЛЕНТА (#2F9E44) «ФАКТ ДЕМО-ПРОГОНА — pytorch/pytorch, --start 2025-01-01 --end 2025-01-02»:
  «download: 48 файлов · downloaded 0 · skipped 48 · transform 51,5 с: 8 587 249 строк raw → 2 021 clean, 0 rejected»
  «quality PASS (WARN payload_size_sane) · silver 2 021 (1 партиция event_month=2025-01)»
  «gold: fact_events 2 021 · dim_event_type 10 · dim_repo 1 · dim_actor 214 · dim_date 47 · dim_topic 1 · daily_mart 2 · repo_mart 2 · topic_mart 2 · actor_mart 214 · pr_mart 113 · reconcile passed 3/3»
  «KPI: Development Pulse 11 016,5 · Community Engagement 0,36665 · Contributor Breadth 105,8882 · Topic Momentum ml +506,6 %»
  «отчёты: bi_report.html (2 021 событие, тема ml) и repo_report/report.html (9 PNG) · повторный запуск ~31 с (transform NOOP), первый ~2 мин 15 с»

НИЖНЯЯ КРАСНАЯ ЛЕНТА (#E63946) «ОГРАНИЧЕНИЯ ПО ДАННЫМ»:
  «в окне 2025-01-01…2025-02-04 (831 файл RAW) и на HF-зеркале 2025-06-01…07 (168 файлов) у аккаунта FelixTheCatW событий 0 — скан всех файлов»
  «data.gharchive.org сейчас отдаёт ~0,45 КБ/с на соединение (8 соединений ~4,5 КБ/с) — новые часы не скачать; HF-зеркало 2025-06-01…07 — ~8 МБ/с на файл (--base-url)»
  «когда сеть позволит: uv run python -m src.run_repo FelixTheCatW/study-etl --start 2026-12-14 --end 2026-12-16»
```

---

## 5. Лист 05 — карта отчётов (`05_reports_map.png`)

Готовый лист:

![05_reports_map](schemes/05_reports_map.png)

Промпт (копировать целиком):

```
Сделай одну картинку-инфографику 16:9, высокое разрешение (4K), светлый фон #F7F8FA, плоский
современный технический стиль, скругления 12 px, тонкие тени, без градиентов, 3D, фото, логотипов
и водяных знаков. Подписи на русском, имена файлов, полей и метрик — латиницей моноширинным шрифтом.
Текст и числа ДОСЛОВНО, ничего не выдумывай; шрифт крупный, элементы не пересекаются.

ЗАГОЛОВОК: «GH Archive ETL/BI — карта отчётов».
ПОДЗАГОЛОВОК: «BI-отчёт по всему рынку и отчёт по одному репозиторию · окно 2025-01-01…2025-02-04».

ВЕРХ — зелёная карточка (#2F9E44) «Слои данных»:
  «RAW 831 файл · 74 ГБ → CLEAN 150 007 (23 колонки) → Data Quality Gate PASS (WARN payload_size_sane 0,004911) → SILVER 150 007 → DWH fact_events 150 007 + 5 измерений → Gold: daily_mart 140 · repo_mart 799 · topic_mart 140 · actor_mart 36 225 · pr_mart 7 199»
  мелко «35 дней · 26 репозиториев · 4 темы».
От неё две стрелки вниз: влево — в бирюзовую колонку «BI-отчёт», вправо — в оранжевую колонку «Отчёт по репозиторию».

ЛЕВАЯ КОЛОНКА (шапка #1098AD) «BI-отчёт (весь рынок)»:
  файл «reports/bi_report.html · ~220 КБ · автономный: CSS inline, 4 PNG в base64, без CDN»;
  четыре карточки KPI: «Development Pulse 26 097,0571 коммитов/день», «Community Engagement 0,400488», «Contributor Breadth 231,1825», «Topic Momentum DoD: cnn +5,35 % · diffusion −37,46 % · ml −35,91 % · transformers −32,13 %»;
  четыре миниатюры-иконки графиков с подписями: «heatmap — день недели × час», «pareto — топ-20 акторов», «slope — доли тем по дням», «funnel — Watch → Fork → PR opened → PR merged» (каждый файл reports/charts/*.png);
  строки списком: «таблицы: Темы · Репозитории анализа (все, со ссылками на отчёт и GitHub)», «фильтры report_config.json: period · topic · repo (пример topic=diffusion → 3 события вместо 150 007)», «metrics_dictionary.json — 13 метрик».

ПРАВАЯ КОЛОНКА (шапка #F08C00) «Отчёт по репозиторию» — девять карточек графиков, сгруппированных
скобками-подложками по группам, у каждой карточки имя файла и 1–2 строки «что показывает»:
  Группа «Активность»: 01_activity.png «Поток активности по категориям событий».
  Группа «Аудитория»: 02_stars.png «Звёзды: новые за день, накопленно и релизы».
  Группа «PR-жизненный цикл»: 03_pr_flow.png «PR-поток: открытия, закрытия, merge и хвост»; 04_pr_life.png «Сколько времени PR живёт до merge».
  Группа «Поддержка»: 05_issue_sla.png «Скорость первого ответа на issues».
  Группа «Разработка»: 06_review.png «Ревью PR: время до первого ревью и исходы».
  Группа «Сообщество и ритм»: 07_community.png «Состав сообщества: роли и концентрация активности»; 08_heatmap.png «Когда работает репозиторий: день недели × час (UTC)».
  Группа «Аномалии»: 09_anomaly.png «Аномалии дневной активности».
  Под колонкой блок «Пути и примеры»:
  «python -m src.repo_report owner/repo → reports/repos/<owner__repo>/report.html + 01_activity … 09_anomaly.png»
  «pytorch/pytorch — 60 780 событий, 35 дней, report.html 1,17 МБ · ollama/ollama — 18 337 событий, report.html 0,99 МБ»
  «при run_repo: reports/runs/<owner__repo>/repo_report/report.html + те же 9 PNG (демо pytorch/pytorch 2025-01-01…02 — 2 021 событие, report.html 0,77 МБ)»
  «PNG 16×9″ ≈ 1614×926 px · matplotlib Agg · в шапке отчёта окно и пометка о неполном последнем дне»

НИЖНЯЯ СЕРАЯ ЛЕНТА «как считается»:
  «поля Silver: pr_created_at 29 617 · issue_created_at 38 412 · review_state 10 777 · pr_merged_at 2 311»
  «merge_days = datediff(merged_at, opened_at) · payload_size только PushEvent · is_bot = [bot] / -bot (24 бота)»

Легенда: «BI-отчёт» (бирюза), «Отчёт по репозиторию» (оранжевый), «Данные» (зелёный), «4 PNG / 9 PNG / KPI».
```

---

## 6. Лист 06 — обзор проекта для титульного слайда (`06_overview.png`)

Готовый лист:

![06_overview](schemes/06_overview.png)

Промпт (короче — модель держит его стабильно; подходит и для Flash-версии, и для GPT-image):

```
Сделай изображение-инфографику 16:9, 2K–4K, светлый фон #F7F8FA, плоский современный технический
стиль, скругления 12 px, тонкие тени, без градиентов, 3D, фото, логотипов и водяных знаков. Подписи
на русском, имена файлов и метрик — латиницей моноширинным шрифтом. Текст и числа ДОСЛОВНО.

ЗАГОЛОВОК крупно: «GH Archive ETL/BI: активность GitHub-репозиториев».
ПОДЗАГОЛОВОК: «ETL/BI-пайплайн на PySpark · окно 2025-01-01…2025-02-04 · 35 дней · 831 файл · 74 ГБ · 26 репо · 4 темы».

ЦЕНТРАЛЬНАЯ ГОРИЗОНТАЛЬНАЯ ЦЕПОЧКА из семи цветных чипов-карточек со стрелками:
  «RAW 831 файл» (серый) → «CLEAN 150 007 · 23 колонки» (зелёный) → «Data Quality Gate PASS» (янтарный) →
  «Silver 150 007» (синий) → «DWH fact 150 007 + 5 измерений» (фиолетовый) →
  «Gold 5 витрин: 140 / 799 / 140 / 36 225 / 7 199» (оранжевый) → «4 KPI + 4 PNG + bi_report.html» (бирюзовый).
Под цепочкой тонкая полоса: «Reconcile 3/3 passed · commits_sum 913 397 · dim_actor 34 680 (24 бота) · dim_date 831».

СЛЕВА от цепочки блок «Вход»: «GH Archive · часовые .json.gz», «манифест sha256 · NOOP».
СПРАВА блок «Выход»: «bi_report.html (автономный, 4 PNG)», «RepoReport: 9 PNG + HTML», «run_repo: одна команда на репозиторий».

ВНИЗУ три карточки-факта:
  «9 задач DAG · ~44 с · 70 тестов, 2 skipped»
  «pr_mart 7 199 (merged 2 162) · review_state 10 777 · issue SLA 38 412»
  «стек: Python 3.14 · pyspark 4.0.1 · matplotlib · pytest · ruff».

Панель KPI справа внизу (мелко): «Development Pulse 26 097,0571 коммитов/день · Community Engagement 0,400488 · Contributor Breadth 231,1825».
```

---

## 7. Правка одной репликой (Nano Banana умеет точечно редактировать)

Если на картинке одна опечатка/лишний текст — не генерируй заново, ответь модели в том же чате:

```
Измени только следующее: замени «СТАРЫЙ ТЕКСТ» на «НОВЫЙ ТЕКСТ». Композицию, цвета, шрифты,
расположение карточек и все остальные подписи не меняй. Новых элементов и надписей не добавляй.
```

Готовые примеры:

```
В карточке fact_events исправь подпись поля pr_created_at: должно быть «время создания PR (29 617)».
Остальное не меняй.
```

```
Убери с изображения весь текст, кроме перечисленных подписей: <перечисли>. Лишние слова удали,
остальное не меняй.
```

```
Сделай все подписи полей в карточке fact_events крупнее на 20% и увеличь высоту карточки, чтобы
ничего не обрезалось; остальную композицию сохрани.
```

```
Перепиши все подписи на изображении на русский язык, не меняя вёрстку, цвета и числа.
```

```
Поменяй местами карточки dim_actor и dim_repo вместе с их линиями связей; подписи и числа сохрани.
```

---

## 8. Как получить читаемый результат с первого-второго раза

- **Модель и формат.** Nano Banana Pro (`gemini-3-pro-image-preview`) — лучший выбор для кириллицы и
  плотного текста; Nano Banana (`gemini-2.5-flash-image`) годится для листа 06 или лайт-вариантов.
  Всегда 16:9 и 2K/4K: на 1K мелкие подписи расплываются.
- **Один лист = одна картинка.** Не проси несколько схем на одном изображении. Лист 01 самый плотный;
  если текст всё равно мелкий — используй лайт-вариант (только имена+типы) или вынеси `dim_*` в отдельный
  запрос: «нарисуй только пять карточек измерений с полями, 16:9, 4K».
- **Правь, а не перегенерируй.** Точечное редактирование (раздел 7) сохраняет вёрстку; полная
  перегенерация каждый раз меняет компоновку и ломает новые подписи.
- **Проверяй по чек-листу.** Числа и имена полей — из этого файла; при расхождении пришли правку.
- **Другие модели.** GPT-image (ChatGPT — «создай изображение»), Ideogram 3, Recraft, Qwen-Image хорошо
  держат текст — им можно дать те же промпты; для Midjourney / Flux.1 / SDXL бери только лист 06
  (или короткие подписи латиницей) и добавляй:
  `negative prompt: blurry text, gibberish letters, misspelled labels, overlapping text, extra words,
  watermark, signature, logo, photo, 3D render, dark background, neon, gradients, clutter, low resolution`.
- **Если упёрлись в длину текста.** Разбейте промпт: попросите «сначала только карточки (таблицы), без
  описаний», а описания добавьте вторым шагом («добавь под каждое поле короткое русское описание из
  списка: …») — так текст получается аккуратнее.

---

## 9. Чек-лист приёмки изображения

- [ ] Лист 01: fact_events — **23 поля**, 5 измерений, подписи связей (type, actor_id, event_date +
      event_hour, repo_id, topic), dim_date = (event_date, hour) / 831, dim_actor 34 680 / 24 бота,
      dim_event_type 13, dim_repo 26, dim_topic 4, сноски (840 − 9 = 831; payload-поля; is_bot).
- [ ] Лист 02: 5 витрин — 140 / 799 / 140 / 36 225 / **7 199**; ключи и поля совпадают со списком;
      пометки merged = true 2 162 и merge_days 2 162.
- [ ] Лист 03: 11 шагов + оркестратор (~44 с) + FAIL-ветка «STOP: report skipped» + ветка RepoReport/run_repo;
      CLEAN 150 007 / 23 колонки; REJECTED 110; commits_sum 913 397; KPI 26 097,0571 / 0,400488 / 231,1825.
- [ ] Лист 04: 4 зоны (ВХОД → ДОКАЧКА → ВЫПОЛНЕНИЕ → РЕЗУЛЬТАТ); parse_repo, make_cfg (изоляция путей,
      тема other, max_rejected_ratio 0.5), download_missing_raw (48 skipped / 0 downloaded), 9 стадий,
      RepoReport; дерево data/runs/<owner__repo>/ и reports/runs/<owner__repo>/; факты демо 2 021 событие,
      2 дня, ~31 с; ограничения (FelixTheCatW 0 событий, 0,45 КБ/с, HF 8 МБ/с).
- [ ] Лист 05: слева BI-отчёт (4 KPI, 4 PNG, таблицы, фильтры, 13 метрик), справа 9 графиков по 7 группам
      с именами файлов 01…09 и путями reports/repos/<owner__repo>/ и reports/runs/<owner__repo>/repo_report/;
      примеры pytorch/pytorch (60 780) и ollama/ollama (18 337).
- [ ] Лист 06: 7 чипов цепочки с числами и три карточки-факта (9 задач · ~44 с · 70 тестов, 2 skipped).
- [ ] Нет опечаток/искажённых слов, нет лишнего текста, нет обрезанных элементов, нет пересечений;
      все числа сверены с этим файлом и `docs/DATA_DICTIONARY.md`; файл сохранён в `docs/schemes/`
      под правильным именем и открывается без сети.
