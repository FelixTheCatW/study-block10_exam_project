# DATA_DICTIONARY — таблицы, поля и схема БД

Словарь всех таблиц получившейся БД: слой Silver, DWH (`data/gold/dwh/`), Gold-витрины
(`data/gold/<mart>/`), а также RAW- и REJECTED-представления. Термины: RAW — неизменяемые часовые
пакеты; Transform — очистка и приведение типов; CLEAN — принятые строки; REJECTED — отклонённые
строки с причиной отклонения; Data Quality Gate — проверки качества и журнал качества
(`quality_log.json`, `alerts.json`). Типы и числа строк — из
фактического прогона `--full` 18.12.2026 (окно 2025-01-01 … 2025-02-04). Готовые схемы-картинки
(16:9, базовый прогон 831 файл / 150 007 событий) — в `docs/schemes/`, промпты — `docs/SCHEMA_PROMPT.md`.

![Звезда DWH](schemes/01_star_dwh.png)

## Схема: звезда/снежинка DWH

Звезда: `fact_events` в центре, 5 измерений вокруг. Одна ветка снежинки: `dim_repo.topic →
dim_topic.topic` (тема вынесена из репозитория в отдельное измерение). В `fact_events` при этом
остаётся денормализованная колонка `topic` — прямой FK в `dim_topic`.

```
                    +------------------+   type    +------------------+
                    |  dim_event_type  |<----------|                  |
                    | type       PK    |           |                  |
                    | category         |           |    fact_events   |  repo_id   +------------------+
                    +------------------+           |  гранулярность:  |<-----------|     dim_repo     |
                                                   |  одна строка =   |            | repo_id    PK    |
                    +------------------+ actor_id  |  одно событие    |            | repo_name        |
                    |     dim_actor    |<----------|  (150 007 строк) |            | topic      FK    |
                    | actor_id   PK    |           |                  |            +--------+---------+
                    | actor_login      |           | id        PK     |                     | topic
                    | is_bot           |           | type      FK     |                  topic
                    +------------------+           | actor_id  FK     |                     v
                                                   | repo_id   FK     |            +------------------+
                    +------------------+           | event_date  FK   |            |     dim_topic    |
                    |     dim_date     |<----------| event_hour  FK   |            | topic      PK    |
                    | event_date  PK * | (event_   | topic     FK     |            +------------------+
                    | hour        PK * |  date,    | event_month      |
                    | day_of_week      |  hour)    | ... всего 23     |     * составной PK
                    | month            |           +------------------+       (event_date, hour)
                    +------------------+
```

Mermaid (то же для рендера в Markdown-просмотрщиках):

```mermaid
erDiagram
    fact_events }o--|| dim_event_type : "type"
    fact_events }o--|| dim_repo : "repo_id"
    fact_events }o--|| dim_actor : "actor_id"
    fact_events }o--|| dim_date : "event_date + event_hour"
    fact_events }o--|| dim_topic : "topic"
    dim_repo }o--|| dim_topic : "topic (ветка снежинки)"
```

Gold-витрины — агрегаты над `fact_events` (каждая витрина — самостоятельный Parquet, связь через
ключевые колонки, а не FK):

```
fact_events ──► daily_mart  (event_date × topic)        140 строк
            ──► repo_mart   (repo_name × event_date)    799 строк
            ──► topic_mart  (topic × event_date)        140 строк
            ──► actor_mart  (actor_login × topic)     36 225 строк
            ──► pr_mart     (repo_name × pr_number)     7 199 строк
```

Слои источника (не часть звезды, но от них всё строится):

```
RAW (gz JSONL, 831 файл) ──► CLEAN (Parquet, 150 007) ──► SILVER (Parquet, event_month) ──► факт/измерения/витрины
                         └─► REJECTED (JSONL, 110)
```

## 1. fact_events — 150 007 строк, `data/gold/dwh/fact_events` (Parquet)

Гранулярность: одна строка = одно событие GitHub (PushEvent, WatchEvent, …) целевого репозитория.
Колонки совпадают со схемой Silver (§4.4) — это денормализованный факт.

| Поле | Тип | Что означает / зачем |
|---|---|---|
| `id` | string | Идентификатор события GH Archive (уникальный ключ факта; дубли отсеиваются в Silver) |
| `type` | string | Тип события GitHub (PushEvent, PullRequestEvent, IssuesEvent, …); FK → `dim_event_type.type` |
| `created_at` | timestamp | Время события UTC (из строки `created_at` исходника, формат `yyyy-MM-dd'T'HH:mm:ss'Z'`) |
| `event_date` | date | Дата события (производная от `created_at`); удобна для группировок по дням и как часть FK → `dim_date` |
| `event_hour` | int | Час события 0–23 (производная); часть FK → `dim_date.hour`, для heatmap «день × час» |
| `event_month` | string | Месяц события `yyyy-MM` (производная); колонка партиционирования Silver |
| `actor_id` | bigint | Числовой ID пользователя GitHub; FK → `dim_actor.actor_id` (стабильнее логина) |
| `actor_login` | string | Логин пользователя (как пришёл, без изменений); для отчётов и `actor_mart` |
| `repo_id` | bigint | Числовой ID репозитория; FK → `dim_repo.repo_id` |
| `repo_name` | string | Полное имя `owner/repo`; отображаемая колонка и ключ `repo_mart`/`pr_mart` |
| `org_login` | string | Логин организации, если событие пришло из org-репозитория (иначе null) — задел для анализа по организациям |
| `topic` | string | Тема репозитория (`ml`, `transformers`, `cnn`, `diffusion`) по `topics_mapping` из конфига; денормализована, FK → `dim_topic.topic` |
| `payload_size` | bigint | Для PushEvent — `payload.size`, число коммитов в пуше (метрика Development Pulse, `commits_sum`); для остальных типов null |
| `pr_action` | string | Для PullRequestEvent — `payload.action` (`opened`/`closed`/`reopened`/…); считается только у PR, иначе null |
| `pr_number` | bigint | Номер PR: у PullRequestEvent — `payload.number`, у PullRequestReviewEvent / PullRequestReviewCommentEvent — `payload.pull_request.number`; ключ `pr_mart` вместе с `repo_name` |
| `pr_merged` | boolean | Для PullRequestEvent — `payload.pull_request.merged` (признак merge); иначе null |
| `pr_merged_at` | timestamp | Для PullRequestEvent — время merge `payload.pull_request.merged_at`; иначе null; из него `merge_days` |
| `pr_created_at` | timestamp | Время создания PR из `payload.pull_request.created_at` (есть у PullRequestEvent/ReviewEvent/ReviewCommentEvent); позволяет считать `merge_days` и время до ревью даже для PR, открытых до окна |
| `issue_action` | string | Для IssuesEvent — `payload.action` (opened/closed/…); иначе null; задел для воронки по issue |
| `issue_number` | bigint | Номер issue из `payload.issue.number` (IssuesEvent и IssueCommentEvent); связывает комментарии с issue — основа расчёта времени до первого ответа |
| `issue_created_at` | timestamp | Время создания issue из `payload.issue.created_at` (IssuesEvent и IssueCommentEvent); точка отсчёта «времени до первого ответа» |
| `release_tag` | string | Для ReleaseEvent — `payload.release.tag_name` (тег релиза); иначе null; для Release Cadence |
| `review_state` | string | Для PullRequestReviewEvent — `payload.review.state` (approved / changes_requested / commented / dismissed); иначе null; исход ревью |

## 2. Измерения DWH (`data/gold/dwh/`)

### dim_event_type — 13 строк

Справочник типов событий с укрупнённой категорией (убирает `CASE` из всех запросов).

| Поле | Тип | Что означает / зачем |
|---|---|---|
| `type` | string | Тип события (PK): CreateEvent, DeleteEvent, ForkEvent, GollumEvent, IssueCommentEvent, IssuesEvent, MemberEvent, PullRequestEvent, PullRequestReviewCommentEvent, PullRequestReviewEvent, PushEvent, ReleaseEvent, WatchEvent |
| `category` | string | Категория: `push` (PushEvent), `pr` (PullRequestEvent, PullRequestReviewEvent, PullRequestReviewCommentEvent), `issue` (IssuesEvent, IssueCommentEvent), `watch` (WatchEvent), `fork` (ForkEvent), `release` (ReleaseEvent), `other` (CreateEvent, DeleteEvent, GollumEvent, MemberEvent) |

### dim_repo — 26 строк

Справочник репозиториев анализа.

| Поле | Тип | Что означает / зачем |
|---|---|---|
| `repo_id` | bigint | ID репозитория GitHub (PK) |
| `repo_name` | string | `owner/repo` — человекочитаемое имя, ключ витрин `repo_mart`/`pr_mart` |
| `topic` | string | Тема репозитория; FK → `dim_topic.topic` (ветка снежинки) |

### dim_actor — 34 680 строк

Справочник акторов (пользователей/ботов), совершавших события.

| Поле | Тип | Что означает / зачем |
|---|---|---|
| `actor_id` | bigint | ID пользователя (PK) |
| `actor_login` | string | Логин (как в потоке) |
| `is_bot` | boolean | Признак бота: логин оканчивается на `[bot]` или `-bot` (regex `(?i)(\[bot\]\|-bot$)`); в данных 24 бота. Не удаляются из факта, но позволяют исключить их из Breadth/концентрации |

### dim_date — 831 строка

Календарь в гранулярности «дата × час» (35 суток × 24 = 840 «день×час» окна минус 9 пропущенных часов 2025-02-04 → 831).

| Поле | Тип | Что означает / зачем |
|---|---|---|
| `event_date` | date | Дата (часть составного PK) |
| `hour` | int | Час 0–23 (часть составного PK); итог — ключ `(event_date, hour)` |
| `day_of_week` | int | День недели по Spark `dayofweek`: 1 = воскресенье … 7 = суббота; для heatmap/анализа будней |
| `month` | int | Номер месяца (1–2 в окне); для месячных срезов |

### dim_topic — 4 строки

Справочник тем.

| Поле | Тип | Что означает / зачем |
|---|---|---|
| `topic` | string | Тема (PK): `cnn`, `diffusion`, `ml`, `transformers` |

## 3. Silver — 150 007 строк, `data/silver/event_month=YYYY-MM/` (Parquet, 2 партиции)

Колонки те же 23, что у `fact_events` (см. таблицу выше; при чтении `event_month` приходит из имени
партиции). Отличия: колонка `event_month` — ключ партиционирования (`2025-01`, `2025-02`), дублей
`id` нет (`row_number() over (partition by id order by created_at) = 1`), запись — dynamic overwrite
затронутых месяцев. Партиции: `2025-01` (январь) и `2025-02` (1–4 февраля).

Расширение схемы (18.12.2026, 23 колонки вместо 19): добавлены `pr_created_at`
(`payload.pull_request.created_at` — время создания PR у PR/Review/ReviewComment-событий),
`issue_number` и `issue_created_at` (`payload.issue.number` / `payload.issue.created_at` у IssuesEvent
и IssueCommentEvent), `review_state` (`payload.review.state` у PullRequestReviewEvent). Они дают
время до первого ответа на issue, время до первого ревью PR и merge_days для PR, открытых до окна
(используются в `src/repo_report.py`).

## 4. REJECTED — 110 строк, `data/rejected/*.json` (JSONL)

Отклонённые mapped-события (все 110 — `unknown_event_type`) с причиной отклонения и исходной строкой.

| Поле | Тип | Что означает / зачем |
|---|---|---|
| `id` | string | ID события (если распарсился) |
| `type` | string | Тип события из исходника (например, CommitCommentEvent — вне 14 разрешённых) |
| `created_at` | string | Исходная строка времени (как пришла) |
| `repo_name` | string | `repo.name` исходного события |
| `actor_login` | string | `actor.login` исходного события |
| `reject_reason` | string | Причина отклонения: `parse_error`, `missing_required_field:<field>`, `invalid_timestamp`, `unknown_event_type` |
| `raw` | string | Содержимое `_corrupt` (битая JSON-строка) — только для `parse_error`, иначе null |
| `_file` | string | Путь raw-файла, из которого пришло событие (трассировка до источника) |

## 5. Gold-витрины (`data/gold/<mart>/`, Parquet)

![Gold-витрины](schemes/02_gold_marts.png)

### daily_mart — 140 строк (event_date × topic)

| Поле | Тип | Что означает / зачем |
|---|---|---|
| `event_date` | date | Дата (часть ключа) |
| `topic` | string | Тема (часть ключа) |
| `total_events` | bigint | Всего событий темы за день |
| `push_events` | bigint | Событий категории push (PushEvent) |
| `pr_events` | bigint | Событий категории pr (PullRequestEvent + PullRequestReviewEvent + PullRequestReviewCommentEvent) |
| `issue_events` | bigint | Событий категории issue (IssuesEvent + IssueCommentEvent) |
| `watch_events` | bigint | WatchEvent (звёзды) |
| `fork_events` | bigint | ForkEvent (форки) |
| `distinct_repos` | bigint | Число различных репозиториев в срезе |
| `distinct_actors` | bigint | Число различных акторов в срезе |
| `commits_sum` | bigint | Сумма `payload_size` по PushEvent (число коммитов; 0 если пусто) |

### repo_mart — 799 строк (repo_name × event_date)

| Поле | Тип | Что означает / зачем |
|---|---|---|
| `repo_name` | string | Репозиторий (часть ключа) |
| `event_date` | date | Дата (часть ключа) |
| `topic` | string | Тема репозитория — из `dim_repo` через явный broadcast join (`/*+ BROADCAST(dr) */`) |
| `total_events` | bigint | Всего событий репозитория за день |
| `noise_ratio` | double | `push_events / total_events` — доля «шумных» push-событий (Noise Ratio) |
| `discussion_ratio` | double | `(IssuesEvent + IssueCommentEvent + PullRequestReviewEvent) / total_events` — доля обсуждений |
| `pr_opened` | bigint | PullRequestEvent с `pr_action = opened` |
| `pr_merged` | bigint | PullRequestEvent с `pr_action = closed` и `pr_merged = true` |
| `merge_rate` | double | `pr_merged / pr_opened`; null, если `pr_opened = 0` (деление защищено) |
| `avg_commit_size` | double | Средний `payload_size` по PushEvent (коммитов на push); null, если пушей нет |
| `watch_events` | bigint | WatchEvent за день |
| `fork_events` | bigint | ForkEvent за день |
| `distinct_actors` | bigint | Различных акторов за день |

### topic_mart — 140 строк (topic × event_date)

| Поле | Тип | Что означает / зачем |
|---|---|---|
| `event_date` | date | Дата (часть ключа) |
| `topic` | string | Тема (часть ключа) |
| `total_events` | bigint | Событий темы за день |
| `topic_share` | double | Доля темы в дне: `total_events / сумма total_events по дню` (оконная SUM) |
| `top_repo` | string | Самый активный репозиторий темы за день (`MAX_BY(repo_name, repo_cnt)`) |
| `distinct_repos` | bigint | Различных репозиториев темы за день |
| `distinct_actors` | bigint | Различных акторов темы за день |
| `commits_sum` | bigint | Сумма `payload_size` PushEvent темы за день (0 если пусто) |

### actor_mart — 36 225 строк (actor_login × topic)

| Поле | Тип | Что означает / зачем |
|---|---|---|
| `actor_login` | string | Логин актора (часть ключа) |
| `topic` | string | Тема (часть ключа) |
| `total_events` | bigint | Всего событий актора в теме |
| `push_events` | bigint | PushEvent в теме |
| `pr_events` | bigint | События категории pr в теме |
| `issue_events` | bigint | События категории issue в теме |
| `rank_in_topic` | int | `RANK() OVER (PARTITION BY topic ORDER BY total_events DESC)` — место актора в теме (равные значения получают одинаковый ранг) |

### pr_mart — 7 199 строк (repo_name × pr_number)

| Поле | Тип | Что означает / зачем |
|---|---|---|
| `repo_name` | string | Репозиторий (часть ключа) |
| `pr_number` | bigint | Номер PR (часть ключа) |
| `topic` | string | Тема репозитория (`FIRST(topic)` по событиям PR) |
| `opened_at` | timestamp | Время создания PR: `COALESCE(min(pr_created_at), min(created_at события opened))`; с расширенной Silver это `payload.pull_request.created_at`, поэтому заполняется и для PR, открытых до окна |
| `merged_at` | timestamp | `max(pr_merged_at)` по событиям PR; null, если не смержен |
| `merged` | boolean | Был ли merge (`max(pr_merged) = true`) |
| `merge_days` | int | `datediff(merged_at, opened_at)` — время жизни PR в днях; null, если нет `opened_at` или `merged_at` |

В актуальном прогоне (18.12.2026): 7 199 строк, `merged = true` — 2 162, `merge_days` заполнен у всех 2 162.

## 6. Как соединять (join keys)

| Откуда | Куда | Условие |
|---|---|---|
| `fact_events.type` | `dim_event_type.type` | равенство |
| `fact_events.repo_id` | `dim_repo.repo_id` | равенство |
| `fact_events.actor_id` | `dim_actor.actor_id` | равенство |
| `fact_events.event_date` + `event_hour` | `dim_date.event_date` + `hour` | равенство пары |
| `fact_events.topic` | `dim_topic.topic` | равенство |
| `dim_repo.topic` | `dim_topic.topic` | равенство (ветка снежинки) |
| `repo_mart.repo_name`, `pr_mart.repo_name` | `dim_repo.repo_name` | равенство |
| `daily_mart.event_date`, `topic_mart.event_date` | `dim_date.event_date` | равенство |

Пример SQL (Spark SQL):

```sql
-- Repo mart + тема и категория события через измерения
SELECT r.topic, e.category, COUNT(*) AS events
FROM fact_events f
JOIN dim_repo       r ON f.repo_id = r.repo_id
JOIN dim_event_type e ON f.type    = e.type
GROUP BY r.topic, e.category;

-- Среднее время merge PR по темам (витрина pr_mart + dim_topic)
SELECT p.topic, PERCENTILE_APPROX(p.merge_days, 0.5) AS median_days
FROM pr_mart p
WHERE p.merged
GROUP BY p.topic;
```

## 7. Факты согласованности (18.12.2026)

- `fact_events` = Silver = `sum(daily_mart.total_events)` = `sum(topic_mart.total_events)` = 150 007.
- `sum(payload_size)` PushEvent = `sum(daily_mart.commits_sum)` = `sum(topic_mart.commits_sum)` = 913 397.
- `count(distinct repo_name)` в Silver = `dim_repo` = 26; дублей `id` = 0 (сверки — `reports/final_report.json`).
- `dim_date` = 831 = 840 «день×час» окна − 9 пропущенных часов 2025-02-04 (h15–23).
- `dim_actor`: 34 680 акторов, из них 24 бота (`is_bot = true`).
- `dim_event_type`: 13 типов, из них 4 — категория `other` (CreateEvent, DeleteEvent, GollumEvent, MemberEvent).
- `pr_mart`: 7 199 строк, `merged = true` — 2 162, `merge_days` заполнен у 2 162; после расширения Silver `opened_at` берётся и из `pr_created_at` (PR, открытые до окна, тоже получают `merge_days`).
- Заполненность расширенных полей в факте (150 007 строк): `pr_number` 29 617, `pr_created_at` 29 617, `issue_number` 38 412, `issue_created_at` 38 412, `review_state` 10 777 (commented 6 709, approved 3 779, changes_requested 262, dismissed 27), `pr_merged_at` 2 311.
