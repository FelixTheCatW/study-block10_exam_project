# SCHEMA_PROMPT — промпты для рисования схем БД

Файл содержит готовые промпты, чтобы получить красивые и наглядные схемы:
1. **Мастер-промпт** (для сильного LLM: Claude / GPT / Gemini / DeepSeek) — выдаёт 2 автономных
   HTML/SVG-файла: звезда-снежинка DWH с описанием всех таблиц и полей + схема пайплайна слоёв.
2. **Короткий вариант** — Mermaid/PlantUML-код для Markdown/Confluence/GitLab.
3. **Вариант-ТЗ для draw.io / Figma / Excalidraw** — если рисует человек или дизайн-инструмент.
4. **Чек-лист приёмки** готовой схемы.

---

## 1. Мастер-промпт (копировать целиком)

```
Ты — технический иллюстратор и BI-архитектор. Построй две самостоятельные схемы базы данных
проекта «GH Archive ETL/BI» (окно 2025-01-01…2025-02-04, 35 дней, 150 007 событий).

ВЫХОД — два отдельных файла, только код, без пояснений вокруг:
  1) schema_star.html  — схема-звезда/снежинка DWH с описанием таблиц и полей;
  2) schema_pipeline.html — схема пайплайна слоёв RAW → … → отчёт.
Каждый файл полностью автономный: HTML5 + inline CSS + inline SVG; НИКАКИХ внешних CDN, шрифтов,
картинок и JS-библиотек; работает при открытии локально (file://); ширина холста 1920–2600 px,
`viewBox`, масштабируется, фон светлый #F7F8FA, печать на A3 возможна.

=== СХЕМА 1: ЗВЕЗДА / СНЕЖИНКА DWH ===

Компоновка: в центре fact_events; вокруг на равных отступах 5 измерений — dim_event_type (сверху),
dim_actor (слева), dim_date (снизу слева), dim_repo (справа), а от dim_repo вправо-вниз ветка
снежинки → dim_topic. Связи — ортогональные линии с закруглениями, стрелка от FK к PK, подпись на
линии «type», «repo_id», «actor_id», «event_date + event_hour», «topic» и метка кратности N:1.
Связь dim_repo.topic → dim_topic.topic пунктиром с подписью «topic (ветка снежинки)».
Ниже отдельным блоком «Gold-витрины (агрегаты, не FK)»: 5 карточек-витрин с их полями и стрелками
от fact_events (каждая витрина = отдельный Parquet).

Карточка таблицы: шапка с цветом слоя и жирным именем таблицы + бейдж числа строк; строки полей:
слева бейдж PK (золотой ключ) или FK (синяя стрелка-цепочка), имя поля моноширинным шрифтом,
справа тип серым, под именем (или справа от него) короткое смысловое описание поля. Описание
обязательно видно всегда (не только в tooltip); допускается <title> с расшифровкой при наведении.
Начертания: моноширинный для имён полей/типов, sans для описаний; кегль ≥ 12 px при 100% масштабе;
текст не пересекается и не обрезается; каждая карточка не выше 900 px, колонки выровнены; для
широких таблиц — две колонки полей внутри карточки.

Цвета слоёв (шапка карточек): измерения — #4C6FFF, fact — #2F9E44, витрины — #F08C00.
Важно: fact_events (19 колонок) не дублировать списком в двух местах — в схеме витрин полей не
перечислять, только ключи и 2–3 главных поля, а полный список показывать в карточке fact_events.

ЗАГОЛОВОК схемы 1: «GH Archive ETL/BI — модель данных (звезда с веткой снежинки), 150 007 событий».
Подзаголовок: окно 2025-01-01…2025-02-04, 26 репозиториев, 4 темы, 831 часовой файл.
Легенда (обязательно): PK, FK, N:1, партиция, Parquet-таблица; пояснение ветки снежинки.
Сноски внизу: (a) факт денормализован: колонка topic дублирует dim_repo.topic; (b) dim_date —
составной ключ (event_date, hour), 831 строка = 840 «день×час» минус 9 несчитанных часов
2025-02-04 (h15–23); (c) payload_size заполнен только у PushEvent (= payload.size, число коммитов),
остальные pr_*/issue_*/release_* — только у своих типов событий, иначе null; (d) is_bot = логин
заканчивается на [bot] или -bot (24 бота).

ДАННЫЕ ДЛЯ СХЕМЫ 1 (использовать ТОЛЬКО эти таблицы и поля; ничего не придумывать):

fact_events — 150 007 строк, Parquet, гранулярность «одна строка = одно событие», data/gold/dwh/fact_events
  id             string      PK  — идентификатор события GH Archive
  type           string      FK→dim_event_type.type — тип события GitHub
  created_at     timestamp       — время события UTC
  event_date     date            — дата события (производная от created_at)
  event_hour     int             — час события 0–23 (производная)
  event_month    string          — месяц yyyy-MM (колонка партиционирования Silver)
  actor_id       bigint      FK→dim_actor.actor_id — числовой ID пользователя
  actor_login    string          — логин пользователя как в потоке
  repo_id        bigint      FK→dim_repo.repo_id — числовой ID репозитория
  repo_name      string          — полное имя owner/repo
  org_login      string          — логин организации-владельца (nullable)
  topic          string      FK→dim_topic.topic — тема репо: ml, transformers, cnn, diffusion
  payload_size   bigint          — PushEvent: payload.size = число коммитов (иначе null)
  pr_action      string          — PullRequestEvent: payload.action (opened/closed/…), иначе null
  pr_number      bigint          — PullRequestEvent: номер PR (payload.number), иначе null
  pr_merged      boolean         — PullRequestEvent: признак merge (payload.pull_request.merged)
  pr_merged_at   timestamp       — PullRequestEvent: время merge (payload.pull_request.merged_at)
  issue_action   string          — IssuesEvent: payload.action, иначе null
  release_tag    string          — ReleaseEvent: payload.release.tag_name, иначе null

dim_event_type — 13 строк
  type           string      PK  — тип события (13 значений: CreateEvent, DeleteEvent, ForkEvent,
                                   GollumEvent, IssueCommentEvent, IssuesEvent, MemberEvent,
                                   PullRequestEvent, PullRequestReviewCommentEvent,
                                   PullRequestReviewEvent, PushEvent, ReleaseEvent, WatchEvent)
  category       string          — укрупнённая категория: push (PushEvent), pr (PullRequestEvent,
                                   PullRequestReviewEvent, PullRequestReviewCommentEvent),
                                   issue (IssuesEvent, IssueCommentEvent), watch (WatchEvent),
                                   fork (ForkEvent), release (ReleaseEvent), other (Create/Delete/
                                   Gollum/Member)

dim_repo — 26 строк
  repo_id        bigint      PK  — ID репозитория GitHub
  repo_name      string          — owner/repo (ключ витрин repo_mart и pr_mart)
  topic          string      FK→dim_topic.topic — тема репозитория

dim_actor — 34 680 строк
  actor_id       bigint      PK  — ID пользователя GitHub
  actor_login    string          — логин
  is_bot         boolean         — логин оканчивается на [bot] или -bot (в данных 24 бота)

dim_date — 831 строка, составной PK (event_date, hour)
  event_date     date        PK* — дата
  hour           int         PK* — час 0–23 (ключ вместе с event_date)
  day_of_week    int             — день недели Spark dayofweek: 1=воскресенье … 7=суббота
  month          int             — номер месяца (1–2 в окне)

dim_topic — 4 строки
  topic          string      PK  — тема: cnn, diffusion, ml, transformers

Gold-витрины («агрегаты над fact_events», отдельные Parquet в data/gold/<имя>/):
daily_mart — 140 строк, ключ (event_date, topic):
  event_date date, topic string,
  total_events bigint — всего событий темы за день,
  push_events bigint — PushEvent, pr_events bigint — категория pr, issue_events bigint — категория issue,
  watch_events bigint — WatchEvent, fork_events bigint — ForkEvent,
  distinct_repos bigint — различных репозиториев, distinct_actors bigint — различных акторов,
  commits_sum bigint — сумма payload_size по PushEvent (0 если пусто).

repo_mart — 799 строк, ключ (repo_name, event_date):
  repo_name string, event_date date, total_events bigint,
  noise_ratio double — push_events/total_events,
  discussion_ratio double — (IssuesEvent+IssueCommentEvent+PullRequestReviewEvent)/total_events,
  pr_opened bigint — PullRequestEvent action=opened,
  pr_merged bigint — PullRequestEvent action=closed и pr_merged=true,
  merge_rate double — pr_merged/pr_opened (null если opened=0),
  avg_commit_size double — avg(payload_size) по PushEvent,
  watch_events bigint, fork_events bigint, distinct_actors bigint.

topic_mart — 140 строк, ключ (topic, event_date):
  event_date date, topic string, total_events bigint,
  topic_share double — доля темы в событиях дня (оконная SUM),
  top_repo string — самый активный репозиторий темы за день (MAX_BY),
  distinct_repos bigint, distinct_actors bigint, commits_sum bigint.

actor_mart — 36 225 строк, ключ (actor_login, topic):
  actor_login string, topic string, total_events bigint,
  push_events bigint, pr_events bigint, issue_events bigint,
  rank_in_topic int — RANK() OVER (PARTITION BY topic ORDER BY total_events DESC).

pr_mart — 6 870 строк, ключ (repo_name, pr_number):
  repo_name string, pr_number bigint, topic string,
  opened_at timestamp — min(created_at) события action=opened (null если PR открыт до окна),
  merged_at timestamp — max(pr_merged_at),
  merged boolean — был ли merge,
  merge_days int — datediff(merged_at, opened_at) (null если нет opened_at или merged_at).

=== СХЕМА 2: ПАЙПЛАЙН СЛОЁВ (LINEAGE) ===

Слева направо сверху вниз, как конвейер с развилками, карточки-слои с цветной шапкой, объёмами
и ключевыми операциями; между карточками стрелки с подписями форматов. Обязательные элементы:

  1. «Источник: data.gharchive.org» (иконка облака) — часовые файлы YYYY-MM-DD-H.json.gz,
     окно 2025-01-01…2025-02-04 (35 суток, 840 файлов), 26 репо / 4 темы.
     Стрелка вниз: HTTP GET, sha256, NOOP (0 HTTP при совпадении) → «RAW».
  2. RAW (серый): data/raw/YYYY-MM-DD/H.json.gz + raw_manifest.json — 831 файл, 74 ГБ,
     174 996 209 строк; пометка «9 часов 2025-02-04 h15–23 не скачаны (throttling), подхватятся как pending».
     Развилка: «Transform: parse JSON, scope=mapped, reject_expr» →
  3. REJECTED (красный, ветка вниз): data/rejected JSONL — 110 строк, причина
     `unknown_event_type` (все 110; CommitCommentEvent и др.);
     и CLEAN (зелёный): data/clean Parquet, 16 файлов — 150 007 строк, 19 колонок.
  4. Quality Gate (янтарный): 6 правил §4.3 (rejected_ratio ≤ 0.05, duplicate_ids = 0,
     null_ratio_required ≤ 0.01, payload_size_sane, clean_not_empty, time_window) →
     quality_log.json (PASS) + alerts.json (WARN payload_size_sane: 0.0049 > 0.001).
     Нарисовать условный переход: при FAIL — красная стрелка в «STOP: Report skipped»,
     при PASS — вниз.
  5. SILVER (синий): data/silver/event_month=YYYY-MM/ — партиции 2025-01, 2025-02; 150 007 строк,
     дублей id 0; дедуп row_number() over (partition by id order by created_at)=1; dynamic overwrite.
  6. DWH (фиолетовый): data/gold/dwh/ — fact_events 150 007 + dim_event_type 13, dim_repo 26,
     dim_actor 34 680, dim_date 831, dim_topic 4; рядом миниатюра звезды (факт в центре и 5 измерений,
     без перечисления полей).
  7. GOLD (оранжевый): 5 витрин — daily_mart 140, repo_mart 799, topic_mart 140, actor_mart 36 225,
     pr_mart 6 870 (Spark SQL по temp view silver).
  8. Reconcile (бирюзовый): 3 сверки — count 150 007 = CLEAN = Silver = сумма витрин;
     sum(payload_size) PushEvent = commits_sum = 913 397; 26 репо = dim_repo, дублей id 0 →
     final_report.json (3/3 passed).
  9. KPI (зелёный): 4 карточки — Development Pulse 26 097,0571 коммитов/день; Community Engagement
     0,400488; Contributor Breadth 231,1825; Topic Momentum (DoD, последний день): cnn +5,35 %,
     diffusion −37,46 %, ml −35,91 %, transformers −32,13 %; + 9 signature-метрик
     (noise 0,147946; discussion 0,327911; merge rate 0,413269; merge velocity 1 дн.; commit size 41,157;
     star velocity 840,69/день; fork→PR 1,330478; концентрация топ-10 0,359563; релизы 27 и 1).
  10. Charts (фиолетовый): 4 PNG — heatmap «день недели × час», Pareto топ-20 акторов,
      slope долей тем по дням, воронка Watch → Fork → PR opened → PR merged.
  11. Report (бирюзовый): bi_report.html (автономный: CSS inline, PNG в base64, без CDN),
      dashboard_spec.json, business_insights.json, report_config.json (period/topic/repo).
  12. Сбоку пунктирная рамка «Оркестратор (--full, 9 задач, 44 с)»: task_log.jsonl, run_summary.json,
      timings.csv (extract 0,05; transform 0,01 NOOP; quality 6,96; silver 3,71; gold 14,31;
      reconcile 2,62; metrics 2,61; charts 2,64; report 1,37 с), alerts.json, state/checkpoint.json.

Цвета слоёв схемы 2: источник #6C757D; RAW #8D99AE; REJECTED #E63946; CLEAN #2F9E44; Quality #FFB703;
SILVER #4C6FFF; DWH #7048E8; GOLD #F08C00; KPI #37B24D; Charts #9C36B5; Report #1098AD;
оркестратор — серый пунктир. Заголовок: «GH Archive ETL/BI — пайплайн данных (RAW → … → отчёт)».

=== ОБЩИЕ ТРЕБОВАНИЯ (ОБЕ СХЕМЫ) ===
- Красота и читаемость: аккуратная сетка, одинаковые скругления (12 px), тени лёгкие, цветовые
  кодировки стабильны; заголовки 24–32 px, имена таблиц 16–18 px, поля 12–13 px; контраст текста
  не ниже WCAG AA; не более 3 цветов вокруг одной карточки; без визуального шума (волнистых линий,
  тяжёлых градиентов, 3D).
- Никаких наложений текста, обрезанных подписей, выходящих за viewBox элементов; отступы между
  карточками ≥ 40 px; линии связей не пересекают текст полей (допустимо пересечение линий между
  собой и соединение под прямым углом).
- Всё описание таблиц и полей — на русском; имена таблиц/полей/типов — латиница как выше.
- Числа в бейджах — с разделителем тысяч (150 007, 36 225); доли — 6 знаков после точки; единицы
  измерения в подписях не смешивать (дни / share / коммиты/день).
- Проверь себя перед выдачей: все поля из списков присутствуют (fact_events 19, dim_event_type 2,
  dim_repo 3, dim_actor 3, dim_date 4, dim_topic 1, daily_mart 11, repo_mart 12, topic_mart 8,
  actor_mart 6, pr_mart 7), все 5 витрин и все 6 правил Quality Gate на схеме, нет ни одного
  выдуманного поля; SVG валиден, HTML открывается без сети.
- В ответе — только два блока кода: сначала ```html schema_star.html```, затем
  ```html schema_pipeline.html```.
```

---

## 2. Короткий вариант: Mermaid / PlantUML (для Markdown/Confluence/GitLab)

Промпт:

```
Преобразуй модель данных из docs/DATA_DICTIONARY.md в Mermaid erDiagram и PlantUML-ER без потери
полей и описаний. Требования: показывать все таблицы (fact_events, dim_event_type, dim_repo,
dim_actor, dim_date, dim_topic) и витрины (daily_mart, repo_mart, topic_mart, actor_mart, pr_mart)
отдельной группой; на связях — имена ключей (type, repo_id, actor_id, event_date+event_hour, topic)
и кратность. Mermaid: erDiagram, строки атрибутов вида `тип имя PK|FK "описание"` (типы
встроенные: string, bigint, int, double, boolean, date, timestamp; пробелы в типе — подчёркивание),
русское описание поля — в двойных кавычках; в конце каждой сущности — комментарий `%%` с числом
строк и смыслом таблицы; составной ключ dim_date помечай текстом в описании полей.
PlantUML: entity с полями {field} и note bottom of для описаний. Выдай только код, без пояснений.
```

---

## 3. Вариант-ТЗ для draw.io / Figma / Excalidraw (человек или дизайн-инструмент)

Промпт:

```
Составь макет-инструкцию (попозиционно, с координатами в сетке 8 px) для схемы-звезды DWH и схемы
пайплайна GH Archive ETL/BI по docs/DATA_DICTIONARY.md. Для каждой карточки таблицы укажи: позицию
(x,y), размер, цвет шапки по слою (измерения #4C6FFF, fact #2F9E44, витрины #F08C00), список строк
полей с бейджами PK🔑/FK→ и короткими описаниями на русском. Для каждой связи — маршрут
ортогонального коннектора, подпись ключа, метку N:1. Добавь легенду, заголовок, подзаголовок и 4
сноски (денормализация topic; dim_date = (event_date, hour), 831 строка; nullable-поля payload_*;
is_bot-правило). Схему 2 — как вертикальный поток из 9 карточек-слоёв с боковой пунктирной рамкой
«Оркестратор»; цвета и числа взять из раздела «СХЕМА 2» мастер-промпта. Результат — таблица
координат + тексты подписей (без программного кода).
```

---

## 4. Чек-лист приёмки схем

- [ ] На схеме 1 есть fact_events (19 полей) + 5 измерений + ветка dim_repo → dim_topic и 5 витрин.
- [ ] У каждого поля видны: имя, тип, признак PK/FK, смысл на русском.
- [ ] На связях подписаны колонки join’а; для dim_date указано `(event_date, hour)`.
- [ ] Есть заголовок, подзаголовок, легенда цветов/бейджей и сноски про null-поля, 831 строку dim_date,
      дублирование topic и правило is_bot.
- [ ] Схема 2 содержит все 9 задач DAG + Quality PASS/WARN + FAIL-ветку «Report skipped» + оркестратор.
- [ ] Файл открывается локально без сети; шрифты ≥ 12 px; ничего не обрезано и не пересекается;
      при печати A3 читаемо.
- [ ] Нет выдуманных полей/таблиц (сверено с docs/DATA_DICTIONARY.md).

---

## 5. Промпты для генерации изображения (Midjourney / Flux / SDXL / Ideogram / DALL·E / GPT-image)

### 5.1 Что важно знать

- Генераторы картинок плохо рисуют длинный текст, особенно кириллицу: на изображении оставляйте
  только короткие подписи — имя таблицы, число строк, 3–5 ключевых имён полей латиницей.
  Полные описания полей — в `docs/DATA_DICTIONARY.md` и на HTML-схеме из раздела 1.
- Лучше всего текст держат Ideogram 3, Recraft, Flux.1 (dev/pro), Qwen-Image, GPT-image; у
  Midjourney — короткие подписи и `--style raw`.
- Одна картинка = одна схема. Формат 16:9, светлый фон, потом апскейл ×2–4.
- Negative prompt обязателен (см. ниже) — иначе модель добавит «мусорные» слова и лишние линии.

### 5.2 Звезда/снежинка DWH — промпт (EN)

```
Clean flat vector infographic of a database star schema, wide 16:9 layout on light off-white
background (#F7F8FA). Center: big rounded white card with green header bar (#2F9E44) titled
"fact_events" and subtitle "150 007 rows". Around it five white rounded cards with blue header
bars (#4C6FFF): top "dim_event_type / 13 rows", left "dim_actor / 34 680 rows", bottom-left
"dim_date / 831 rows", right "dim_repo / 26 rows", and to the right a smaller card "dim_topic /
4 rows" connected by a dashed line from dim_repo. Thin orthogonal connectors with arrowheads
labelled "type", "actor_id", "event_date+hour", "repo_id", "topic" and small "N:1" marks.
Each card shows 4-6 short field lines in monospaced font with tiny gold key icons (PK) and blue
chain icons (FK), light gray type hints right-aligned. Bottom row: five small orange-header cards
(#F08C00): "daily_mart 140", "repo_mart 799", "topic_mart 140", "actor_mart 36 225", "pr_mart
6 870", connected from the center card by thin arrows. Small legend bottom-left: PK, FK, 1:N,
Parquet. Modern professional BI documentation style, 12px rounded corners, subtle shadows, crisp
1px lines, no gradients, no 3D, no clutter, balanced white space, high detail, legible small
monospaced text.
```

Negative: `blurry text, gibberish letters, garbled words, misspelled labels, overlapping text,
extra random words, watermark, signature, photo, 3D render, isometric city, dark background, neon,
heavy gradients, clutter, low resolution, crooked lines`.

Midjourney одной строкой: добавь к тексту выше
`--ar 16:9 --style raw --v 6.1 --q 2 --no blurry text, gibberish, watermark, 3d, dark background`.

### 5.3 Пайплайн слоёв — промпт (EN)

```
Clean flat vector infographic of a data pipeline flow, vertical cascade left to right, wide 16:9
layout on light off-white background (#F7F8FA). Nine rounded white cards with colored header bars,
linked by thick arrows downward: gray "RAW / 831 files / 74 GB" under a cloud icon "gharchive";
a red branch card "REJECTED / 110 rows"; green "CLEAN / 150 007 rows / 19 columns"; amber
"Quality Gate / 6 rules / PASS"; blue "SILVER / 2 partitions / 0 duplicates"; purple "DWH /
fact 150 007 + 5 dims"; orange "GOLD / 5 marts / 140 799 140 36 225 6 870"; teal "Reconcile /
3 of 3 passed / 150 007 + 913 397"; green "KPI / Development Pulse 26 097 commits per day"; violet
"4 PNG charts"; teal "bi_report.html". A small red stop arrow from Quality Gate to a tiny card
"STOP: report skipped". On the right a dashed gray side panel "Orchestrator --full / 9 tasks /
44 s" with tiny rows "task_log, run_summary, timings, alerts". Numbers in bold monospaced font,
short caption text only, small color legend bottom-left. Flat modern technical infographic,
consistent 12px corners, subtle shadows, crisp connectors, no gradients, no 3D, no clutter.
```

Negative: тот же, что для 5.2.

### 5.4 Вариант с русскими подписями (Ideogram 3 / Recraft / GPT-image)

```
Нарисуй плоскую векторную инфографику «GH Archive ETL/BI — модель данных» на светлом фоне.
В центре карточка с зелёной шапкой «fact_events — 150 007 строк», вокруг пять карточек с синими
шапками: «dim_event_type — 13», «dim_actor — 34 680», «dim_date — 831», «dim_repo — 26»,
«dim_topic — 4». Справа внизу ряд из пяти оранжевых карточек-витрин: «daily_mart — 140»,
«repo_mart — 799», «topic_mart — 140», «actor_mart — 36 225», «pr_mart — 6 870». Тонкие
ортогональные стрелки соединяют карточки, подписи на стрелках: «type», «actor_id», «repo_id»,
«topic», «event_date + hour». В каждой карточке 4–5 строк полей моноширинным шрифтом с
маленькими значками-ключами ⋯ PK/FK. Внизу легенда: PK, FK, 1:N, Parquet. Всё лаконично,
современно, шрифты крупные и чёткие, без лишних слов и искажённых букв.
```

Negative (RU-моделям): `размытый текст, бессмысленные буквы, опечатки, лишние слова, наложенный
текст, водяной знак, 3D, тёмный фон, неон, перегруженность`.

