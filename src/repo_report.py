"""Отчёт по одному репозиторию: 9 крупных PNG-графиков и автономный HTML с пояснениями."""

from __future__ import annotations

import argparse
import base64
import statistics
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import numpy as np
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .checkpoint import now_iso
from .config import load_config, repo_slug
from .spark_session import get_spark

CATEGORIES = {
    "housekeeping": "Служебное (ветки/теги)",
    "push": "Push (коммиты)",
    "pr": "Pull Request",
    "issue": "Issues и комментарии",
    "watch": "Звёзды (Watch)",
    "fork": "Форки",
    "release": "Релизы",
    "other": "Прочее",
}
TYPE_CATEGORY = {
    "PushEvent": "push",
    "PullRequestEvent": "pr",
    "PullRequestReviewEvent": "pr",
    "PullRequestReviewCommentEvent": "pr",
    "IssuesEvent": "issue",
    "IssueCommentEvent": "issue",
    "WatchEvent": "watch",
    "ForkEvent": "fork",
    "ReleaseEvent": "release",
    "CreateEvent": "housekeeping",
    "DeleteEvent": "housekeeping",
}
COLORS = {
    "housekeeping": "#adb5bd",
    "push": "#2f9e44",
    "pr": "#4c6fff",
    "issue": "#e8590c",
    "watch": "#fcc419",
    "fork": "#ae3ec9",
    "release": "#e64980",
    "other": "#dee2e6",
}
DAY_NAMES = ["Вс", "Пн", "Вт", "Ср", "Чт", "Пт", "Сб"]
SIZE = (16, 9)
CSS = (
    "body{font-family:Arial,Helvetica,sans-serif;margin:0;background:#f7f8fa;color:#212529}"
    "main{max-width:1560px;margin:0 auto;padding:28px 32px 64px}h1{font-size:30px;margin:0 0 4px}"
    ".meta{color:#495057;margin:0 0 22px;font-size:15px}"
    "section{background:#fff;border:1px solid #dee2e6;border-radius:12px;padding:20px 24px;margin:0 0 26px}"
    "h2{font-size:22px;margin:0 0 8px}.note{font-size:16px;line-height:1.5;color:#343a40;margin:0 0 14px}"
    "img{width:100%;height:auto;border:1px solid #e9ecef;border-radius:8px;display:block}"
)


def collect(df: DataFrame) -> list[dict]:
    """Собрать DataFrame в список словарей."""
    return [row.asDict() for row in df.collect()]


def fmt_num(value: float) -> str:
    """Число с пробелами разрядов, без дробной части."""
    return f"{value:,.0f}".replace(",", " ")


def fmt_1(value) -> str:
    """Число с одним знаком после запятой; «н/д» для None."""
    return "н/д" if value is None else f"{value:.1f}"


def load_repo(spark: SparkSession, cfg: dict, repo: str) -> DataFrame:
    """Silver только по одному репозиторию (имя сравнивается без учёта регистра)."""
    s = spark.read.parquet(cfg["paths"]["silver"])
    return s.filter(F.lower(F.col("repo_name")) == repo.strip().lower()).cache()


def daily_activity(s: DataFrame) -> dict:
    """События по дням в разрезе категорий: даты и матрица категория → счётчики."""
    rows = collect(s.groupBy("event_date", "type").count())
    dates = sorted({row["event_date"] for row in rows})
    index = {day: i for i, day in enumerate(dates)}
    matrix = {cat: [0] * len(dates) for cat in CATEGORIES}
    for row in rows:
        matrix[TYPE_CATEGORY.get(row["type"], "other")][index[row["event_date"]]] += row["count"]
    return {"dates": dates, "matrix": matrix}


def stars_series(s: DataFrame, dates: list) -> list[int]:
    """Число новых звёзд (WatchEvent) по дням окна."""
    counts = {
        row["event_date"]: row["count"]
        for row in collect(s.filter(F.col("type") == "WatchEvent").groupBy("event_date").count())
    }
    return [counts.get(day, 0) for day in dates]


def releases(s: DataFrame) -> list[dict]:
    """Релизы репозитория: дата и тег."""
    return collect(
        s.filter(F.col("type") == "ReleaseEvent").select("event_date", "release_tag").orderBy("event_date")
    )


def pr_flow(s: DataFrame, dates: list) -> dict:
    """PR по дням: opened, closed, closed_window (PR из окна), merged и хвост открытых."""
    rows = collect(
        s.filter((F.col("type") == "PullRequestEvent") & F.col("pr_action").isin("opened", "closed"))
        .groupBy("event_date", "pr_action")
        .agg(F.count("*").alias("n"), F.sum(F.when(F.col("pr_merged"), 1).otherwise(0)).alias("merged"))
    )
    opened_prs = (
        s.filter((F.col("type") == "PullRequestEvent") & (F.col("pr_action") == "opened"))
        .select("pr_number")
        .distinct()
    )
    closed_window = collect(
        s.filter((F.col("type") == "PullRequestEvent") & (F.col("pr_action") == "closed"))
        .join(opened_prs, "pr_number", "left_semi")
        .groupBy("event_date")
        .count()
    )
    index = {day: i for i, day in enumerate(dates)}
    opened, closed, merged, closed_win = ([0] * len(dates) for _ in range(4))
    for row in rows:
        i = index.get(row["event_date"])
        if i is None:
            continue
        if row["pr_action"] == "opened":
            opened[i] += row["n"]
        else:
            closed[i] += row["n"]
            merged[i] += row["merged"] or 0
    for row in closed_window:
        i = index.get(row["event_date"])
        if i is not None:
            closed_win[i] += row["count"]
    backlog, acc = [], 0
    for o, c in zip(opened, closed_win, strict=True):
        acc += o - c
        backlog.append(acc)
    return {
        "opened": opened,
        "closed": closed,
        "closed_window": closed_win,
        "merged": merged,
        "backlog": backlog,
    }


def merge_days(s: DataFrame) -> list[int]:
    """merge_days смерженных PR: datediff(merged_at, pull_request.created_at)."""
    rows = collect(
        s.filter(
            (F.col("type") == "PullRequestEvent")
            & F.col("pr_merged")
            & F.col("pr_merged_at").isNotNull()
            & F.col("pr_created_at").isNotNull()
        ).select(
            F.datediff(F.col("pr_merged_at").cast("date"), F.col("pr_created_at").cast("date")).alias("days")
        )
    )
    return [int(row["days"]) for row in rows if row["days"] is not None and row["days"] >= 0]


def pr_closers(s: DataFrame) -> dict:
    """Кто закрывает PR без флага merge: всего закрытий и топ-3 по числу."""
    closed = s.filter(
        (F.col("type") == "PullRequestEvent") & (F.col("pr_action") == "closed") & (~F.col("pr_merged"))
    )
    top = collect(closed.groupBy("actor_login").count().orderBy(F.desc("count")).limit(3))
    return {"count": closed.count(), "top": top}


def issue_response(s: DataFrame) -> dict:
    """Время до первого комментария на issue: часы, сколько открыто, сколько ответили."""
    opened = (
        s.filter(
            (F.col("type") == "IssuesEvent")
            & (F.col("issue_action") == "opened")
            & F.col("issue_number").isNotNull()
        )
        .groupBy("issue_number")
        .agg(F.min(F.coalesce(F.col("issue_created_at"), F.col("created_at"))).alias("created"))
    )
    comments = (
        s.filter((F.col("type") == "IssueCommentEvent") & F.col("issue_number").isNotNull())
        .groupBy("issue_number")
        .agg(F.min("created_at").alias("first_comment"))
    )
    joined = opened.join(comments, "issue_number").withColumn(
        "hours", (F.col("first_comment").cast("long") - F.col("created").cast("long")) / F.lit(3600.0)
    )
    hours = [row["hours"] for row in collect(joined.select("hours")) if row["hours"] >= 0]
    return {"opened": opened.count(), "hours": hours}


def review_latency(s: DataFrame, start: str) -> dict:
    """Время от создания PR (созданных не раньше start) до первого ревью и исходы review.state."""
    created = (
        s.filter(F.col("pr_number").isNotNull() & F.col("pr_created_at").isNotNull())
        .groupBy("pr_number")
        .agg(F.min("pr_created_at").alias("created"))
        .filter(F.col("created") >= F.lit(start).cast("timestamp"))
    )
    reviews = (
        s.filter((F.col("type") == "PullRequestReviewEvent") & F.col("pr_number").isNotNull())
        .groupBy("pr_number")
        .agg(F.min("created_at").alias("first_review"))
    )
    joined = created.join(reviews, "pr_number").withColumn(
        "hours", (F.col("first_review").cast("long") - F.col("created").cast("long")) / F.lit(3600.0)
    )
    hours = [row["hours"] for row in collect(joined.select("hours")) if row["hours"] >= 0]
    states = {
        row["review_state"]: row["count"]
        for row in collect(s.filter(F.col("review_state").isNotNull()).groupBy("review_state").count())
    }
    return {"hours": hours, "states": states}


def community(s: DataFrame) -> dict:
    """Роли акторов, топ-15 по событиям и доля ботов."""
    roles = collect(
        s.groupBy("actor_login").agg(
            F.max((F.col("type") == "PushEvent").cast("int")).alias("push"),
            F.max(
                F.col("type")
                .isin(["PullRequestEvent", "PullRequestReviewEvent", "PullRequestReviewCommentEvent"])
                .cast("int")
            ).alias("pr"),
            F.max(F.col("type").isin(["IssuesEvent", "IssueCommentEvent"]).cast("int")).alias("issue"),
        )
    )
    counts = {"committers": 0, "pr_people": 0, "issue_people": 0, "audience_only": 0}
    for row in roles:
        if row["push"]:
            counts["committers"] += 1
        if row["pr"]:
            counts["pr_people"] += 1
        if row["issue"]:
            counts["issue_people"] += 1
        if not (row["push"] or row["pr"] or row["issue"]):
            counts["audience_only"] += 1
    top = collect(s.groupBy("actor_login").count().orderBy(F.desc("count")).limit(15))
    bot_pct = (
        s.agg(F.avg(F.col("actor_login").rlike(r"(?i)(\[bot\]|-bot$)").cast("double"))).first()[0] or 0.0
    )
    return {"roles": counts, "top": top, "bot_pct": bot_pct, "actors": len(roles)}


def heatmap_grid(s: DataFrame) -> np.ndarray:
    """Матрица 8×24: день недели (dayofweek Spark 1..7) × час."""
    grid = np.zeros((8, 24), dtype=int)
    for row in collect(s.groupBy(F.dayofweek("event_date").alias("dow"), "event_hour").count()):
        grid[row["dow"]][row["event_hour"]] = row["count"]
    return grid


def peak_cell_types(s: DataFrame, dow: int, hour: int) -> list[dict]:
    """Топ-3 типа событий в пиковой ячейке день недели × час."""
    cell = s.filter((F.dayofweek("event_date") == dow) & (F.col("event_hour") == hour))
    return collect(cell.groupBy("type").count().orderBy(F.desc("count")).limit(3))


def days_label(n: int) -> str:
    """Склонение слова «день»: 1 день, 2 дня, 5 дней."""
    if n % 10 == 1 and n % 100 != 11:
        return "день"
    if n % 10 in (2, 3, 4) and n % 100 not in (12, 13, 14):
        return "дня"
    return "дней"


def pctl(values: list, q: float):
    """Перцентиль по списку (ближайший ранг); None для пустого списка."""
    if not values:
        return None
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, max(0, round(q * (len(ordered) - 1))))]


def prepare_axes(title: str, ylabel: str, pad: int = 14, size: tuple = SIZE):
    """Figure и axes с общим стилем графика."""
    fig, ax = plt.subplots(figsize=size)
    ax.set_title(title, fontsize=18, fontweight="bold", loc="left", pad=pad)
    ax.set_ylabel(ylabel, fontsize=12)
    ax.grid(True, axis="y", alpha=0.3, linestyle="--")
    ax.tick_params(labelsize=11)
    ax.spines[["top", "right"]].set_visible(False)
    return fig, ax


def legend_above(axes: list, ncol: int) -> None:
    """Легенда над областью графика (под заголовком) из одной или двух осей."""
    handles, labels = [], []
    for ax in axes:
        h, l = ax.get_legend_handles_labels()
        handles += h
        labels += l
    axes[0].legend(
        handles,
        labels,
        loc="lower left",
        bbox_to_anchor=(0, 1.01),
        ncol=ncol,
        fontsize=10.5,
        frameon=False,
        borderaxespad=0,
    )


def date_axis(ax) -> None:
    """Ось X в формате дат дд.мм."""
    ax.xaxis.set_major_locator(mdates.AutoDateLocator())
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%d.%m"))
    ax.tick_params(axis="x", rotation=45, labelsize=10)


def save(fig, path: Path) -> str:
    """Сохранить график в PNG (с полями под подписи) и закрыть фигуру."""
    fig.savefig(path, dpi=110, bbox_inches="tight")
    plt.close(fig)
    return str(path)


def chart_activity(dates: list, matrix: dict, path: Path) -> str:
    """Stacked area: категории событий по дням."""
    fig, ax = prepare_axes("Активность по категориям событий (событий в день)", "событий", pad=44)
    order = list(CATEGORIES)
    ax.stackplot(
        dates,
        *[matrix[cat] for cat in order],
        labels=[CATEGORIES[cat] for cat in order],
        colors=[COLORS[cat] for cat in order],
    )
    ax.set_ylim(bottom=0)
    legend_above([ax], 8)
    date_axis(ax)
    return save(fig, path)


def chart_stars(dates: list, stars: list, releases_rows: list, path: Path) -> str:
    """Звёзды в день (столбцы), накопленно (линия) и отметки релизов."""
    fig, ax = prepare_axes("Новые звёзды (WatchEvent) по дням и накопленно", "звёзд в день", pad=42)
    ax.bar(dates, stars, color="#fab005", label="новые звёзды")
    ax2 = ax.twinx()
    ax2.plot(dates, np.cumsum(stars), color="#e67700", linewidth=2.6, label="накопленно звёзд")
    ax2.set_ylabel("накопленно звёзд", fontsize=12)
    ax2.tick_params(labelsize=11)
    ax2.spines[["top"]].set_visible(False)
    top = max(stars) if stars and max(stars) > 0 else 1
    for row in releases_rows:
        ax.axvline(row["event_date"], color="#e64980", linestyle=":", linewidth=1.6, label="релиз")
        ax.annotate(
            str(row["release_tag"]),
            (row["event_date"], top),
            xytext=(4, 0),
            textcoords="offset points",
            rotation=90,
            va="top",
            fontsize=9,
            color="#c2255c",
            bbox={"facecolor": "white", "alpha": 0.75, "edgecolor": "none", "pad": 1},
        )
    ax.set_ylim(0, top * 1.125)
    legend_above([ax, ax2], 4)
    date_axis(ax)
    return save(fig, path)


def chart_pr_flow(dates: list, flow: dict, path: Path) -> str:
    """PR по дням: opened / closed / merged и накопленный хвост PR из окна."""
    fig, ax = prepare_axes("PR-поток: открывается, закрывается, мержится", "PR в день", pad=44)
    ax.plot(dates, flow["opened"], color="#4c6fff", linewidth=2.2, label="opened")
    ax.plot(dates, flow["closed"], color="#868e96", linewidth=2.2, label="closed (все)")
    ax.plot(dates, flow["merged"], color="#2f9e44", linewidth=2.2, label="closed & merged")
    ax2 = ax.twinx()
    ax2.plot(
        dates,
        flow["backlog"],
        color="#e8590c",
        linewidth=2.2,
        linestyle="--",
        label="хвост: открытые в окне и ещё не закрытые",
    )
    ax2.set_ylabel("хвост открытых PR", fontsize=12)
    ax2.tick_params(labelsize=11)
    ax2.spines[["top"]].set_visible(False)
    ax.set_ylim(bottom=0)
    legend_above([ax, ax2], 4)
    date_axis(ax)
    return save(fig, path)


def chart_hist(values: list, title: str, xlabel: str, ylabel: str, stats_text: str, path: Path) -> str:
    """Гистограмма распределения с блоком статистик."""
    fig, ax = prepare_axes(title, ylabel)
    if values:
        ax.hist(values, bins=min(30, max(5, len(set(values)))), color="#4c6fff", alpha=0.9, edgecolor="white")
    else:
        ax.text(0.5, 0.5, "нет данных для распределения", ha="center", va="center", transform=ax.transAxes)
    ax.set_xlabel(xlabel, fontsize=12)
    ax.text(
        0.985,
        0.93,
        stats_text,
        transform=ax.transAxes,
        ha="right",
        va="top",
        fontsize=13,
        bbox={"boxstyle": "round,pad=0.5", "facecolor": "#f1f3f5", "edgecolor": "#ced4da"},
    )
    return save(fig, path)


def chart_review(data: dict, path: Path) -> str:
    """Две панели: время до первого ревью (часы) и исходы ревью."""
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=SIZE, gridspec_kw={"width_ratios": [3, 2]})
    if data["hours"]:
        ax1.hist(data["hours"], bins=40, color="#4c6fff", alpha=0.9, edgecolor="white")
    else:
        ax1.text(0.5, 0.5, "нет данных", ha="center", va="center", transform=ax1.transAxes)
    ax1.set_title("Время от создания PR до первого ревью (часы)", fontsize=15, loc="left", pad=12)
    ax1.set_xlabel("часы", fontsize=12)
    ax1.set_ylabel("PR", fontsize=12)
    ax1.grid(True, axis="y", alpha=0.3, linestyle="--")
    states = data["states"]
    names = list(states)
    ax2.barh(names, [states[name] for name in names], color="#2f9e44")
    for index, name in enumerate(names):
        ax2.text(states[name], index, f" {states[name]}", va="center", fontsize=11)
    ax2.set_title("Исходы ревью (review.state)", fontsize=15, loc="left", pad=12)
    ax2.set_xlabel("ревью", fontsize=12)
    ax2.grid(True, axis="x", alpha=0.3, linestyle="--")
    ax2.spines[["top", "right"]].set_visible(False)
    return save(fig, path)


def chart_community(data: dict, events: int, path: Path) -> str:
    """Две панели: роли участников и Pareto топ-15 акторов."""
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=SIZE, gridspec_kw={"width_ratios": [1, 1.6]})
    roles = data["roles"]
    keys = ["committers", "pr_people", "issue_people", "audience_only"]
    labels = ["Коммиттеры (push)", "Участники PR", "Пишущие в issues", "Только звёзды/форки"]
    values = [roles[key] for key in keys]
    ax1.barh(labels[::-1], values[::-1], color=["#adb5bd", "#e8590c", "#4c6fff", "#2f9e44"])
    for index, value in enumerate(values[::-1]):
        ax1.text(value, index, f" {value}", va="center", fontsize=12)
    ax1.set_title("Роли участников (акторов)", fontsize=15, loc="left", pad=12)
    ax1.grid(True, axis="x", alpha=0.3, linestyle="--")
    ax1.spines[["top", "right"]].set_visible(False)
    top = data["top"]
    names = [row["actor_login"] for row in top]
    counts = [row["count"] for row in top]
    ax2.bar(range(len(names)), counts, color="#4c6fff")
    ax2.set_xticks(range(len(names)), names, rotation=75, ha="right", fontsize=9)
    ax2.set_title("Pareto: топ-15 акторов (событий) и накопленная доля", fontsize=15, loc="left", pad=12)
    ax2.grid(True, axis="y", alpha=0.3, linestyle="--")
    ax2.spines[["top"]].set_visible(False)
    ax3 = ax2.twinx()
    ax3.plot(range(len(names)), np.cumsum(counts) / (events or 1), color="#e64980", marker=".", linewidth=2.2)
    ax3.set_ylim(0, 1)
    ax3.set_ylabel("накопл. доля", fontsize=11)
    return save(fig, path)


def chart_heatmap(grid: np.ndarray, path: Path) -> str:
    """Тепловая карта «день недели × час (UTC)»."""
    fig, ax = plt.subplots(figsize=(16, 7))
    image = ax.imshow(grid[1:], aspect="auto", cmap="viridis")
    ax.set_yticks(range(7), DAY_NAMES)
    ax.set_xticks(range(24), [str(hour) for hour in range(24)])
    ax.set_xlabel("час (UTC)", fontsize=12)
    ax.set_title(
        "Активность по дням недели и часам (UTC): число событий",
        fontsize=18,
        fontweight="bold",
        loc="left",
        pad=14,
    )
    ax.tick_params(labelsize=11)
    fig.colorbar(image, ax=ax, label="событий")
    return save(fig, path)


def chart_anomaly(dates: list, totals: list, path: Path) -> dict:
    """Дневные итоги против скользящей медианы ± 3·MAD; вернуть даты выбросов."""
    values = np.array(totals, dtype=float)
    med = np.array([statistics.median(values[max(0, i - 3) : i + 4]) for i in range(len(values))])
    mad = np.array(
        [statistics.median(np.abs(values[max(0, i - 3) : i + 4] - med[i])) for i in range(len(values))]
    )
    band = 3 * mad
    fig, ax = prepare_axes(
        "Дневная активность и аномалии: медиана ± 3·MAD (окно 7 дней)", "событий в день", pad=44
    )
    ax.fill_between(
        dates, np.maximum(med - band, 0), med + band, color="#adb5bd", alpha=0.4, label="зона ±3·MAD"
    )
    ax.plot(dates, med, color="#495057", linewidth=1.8, linestyle="--", label="скользящая медиана")
    ax.plot(dates, values, color="#4c6fff", linewidth=2.2, marker=".", label="событий в день")
    outliers = [
        (dates[i], int(values[i]))
        for i in range(len(values))
        if band[i] > 0 and abs(values[i] - med[i]) > band[i]
    ]
    for day, value in outliers:
        low = value < med[dates.index(day)]
        ax.annotate(
            str(value),
            (day, value),
            xytext=(0, -16 if low else 10),
            textcoords="offset points",
            ha="center",
            va="top" if low else "bottom",
            fontsize=10,
            color="#c92a2a",
            fontweight="bold",
            bbox={"facecolor": "white", "alpha": 0.75, "edgecolor": "none", "pad": 1},
        )
    legend_above([ax], 3)
    date_axis(ax)
    return {"path": save(fig, path), "outliers": outliers, "median": float(np.median(values))}


def img_tag(path: str) -> str:
    """PNG в base64 для вставки в HTML."""
    data = base64.b64encode(Path(path).read_bytes()).decode()
    return f'<img src="data:image/png;base64,{data}" alt="">'


def build_html(repo: str, meta: str, blocks: list[dict]) -> str:
    """Собрать автономную HTML-страницу отчёта по репозиторию."""
    parts = [f"<main><h1>Отчёт по репозиторию {repo}</h1><p class='meta'>{meta}</p>"]
    for block in blocks:
        parts.append(
            f"<section><h2>{block['title']}</h2><p class='note'>{block['text']}</p>{img_tag(block['path'])}</section>"
        )
    parts.append("</main>")
    return (
        "<!doctype html><html lang='ru'><head><meta charset='utf-8'>"
        f"<title>Отчёт: {repo}</title><style>{CSS}</style></head><body>" + "".join(parts) + "</body></html>"
    )


class RepoReport:
    """Отчёт по одному репозиторию: 9 PNG + автономный HTML с пояснениями к каждому графику."""

    def __init__(self, spark: SparkSession, cfg: dict, repo: str):
        self.spark = spark
        self.cfg = cfg
        self.repo = repo
        self.out = Path(
            cfg["paths"].get("repo_report") or Path(cfg["paths"]["reports"]) / "repos" / repo_slug(repo)
        )

    def notes(self, data: dict) -> dict:
        """Тексты пояснений к графикам из посчитанных чисел."""
        dates, days = data["dates"], len(data["dates"])
        total = data["total"]
        share = lambda key: sum(data["matrix"][key]) / (total or 1)
        stars = data["stars"]
        peak_star = max(stars)
        flow = data["flow"]
        md = data["merge_days"]
        issue = data["issue"]
        review = data["review"]
        comm = data["community"]
        roles = comm["roles"]
        st = data["stats"]
        closers = data["closers"]
        top_all = max(data["totals"])
        return {
            "activity": (
                f"За {days} {days_label(days)} в репозитории {fmt_num(total)} событий ({fmt_num(total / days)}/день). "
                f"Служебные события (создание/удаление веток и тегов) — {share('housekeeping'):.0%}, "
                f"push — {share('push'):.0%}, PR — {share('pr'):.0%}, issues — {share('issue'):.0%}, "
                f"звёзды — {share('watch'):.0%}, форки — {share('fork'):.0%}. "
                "График показывает, из чего реально складывается активность: если большую часть занимает "
                "серая полоса служебных событий, рост счётчика событий не означает роста разработки."
            ),
            "stars": (
                f"Новых звёзд за окно: {fmt_num(sum(stars))} (в среднем {sum(stars) / days:.1f} в день); "
                f"максимум — {fmt_num(peak_star)} звёзд {dates[stars.index(peak_star)]}. "
                "Столбцы — звёзды в день, оранжевая линия — накопленно, пунктирные вертикали — релизы. "
                "По графику видно, растёт ли аудитория равномерно или ступенями, и совпадают ли всплески "
                "звёзд с релизами (эффект анонсов)."
            ),
            "pr_flow": (
                f"PR: открыто {fmt_num(sum(flow['opened']))}, закрыто {fmt_num(sum(flow['closed']))} "
                f"(из них PR, открытые в окне, — {fmt_num(sum(flow['closed_window']))}), смержено по флагу "
                f"payload {fmt_num(sum(flow['merged']))}; хвост PR, открытых в окне и ещё не закрытых, "
                f"изменился с {fmt_num(flow['backlog'][0])} до {fmt_num(flow['backlog'][-1])}. "
                f"В среднем открывается {sum(flow['opened']) / days:.1f} PR в день. Пунктирная линия — "
                "растёт ли очередь открытых PR или её разбирают; закрытия PR, открытых до окна, в хвост не входят."
            ),
            "pr_life": (
                f"Смерженных PR (payload.merged=true) в окне: {fmt_num(len(md))}; медиана «от создания до "
                f"merge» — {fmt_1(st['md_p50'])} дн., p90 — {fmt_1(st['md_p90'])} дн. Закрытий без флага "
                f"merge — {fmt_num(closers['count'])}; чаще всего закрывали: "
                + ", ".join(f"{row['actor_login']} ({fmt_num(row['count'])})" for row in closers["top"])
                + ". Если лидер — служебный бот (pytorchmergebot и т.п.), «сырой» merge rate по флагу "
                "занижен: бот закрывает PR, не выставляя merged. График — длительность цикла изменений "
                "для PR, прошедших полный путь."
            ),
            "issue_sla": (
                f"Issues, открытых в окне: {fmt_num(issue['opened'])}; получили хотя бы один комментарий: "
                f"{fmt_num(len(issue['hours']))} ({len(issue['hours']) / (issue['opened'] or 1):.0%}). "
                f"Время до первого ответа: медиана {fmt_1(st['issue_p50'])} ч, p90 {fmt_1(st['issue_p90'])} ч. "
                "Это прокси скорости поддержки: чем короче хвост, тем быстрее пользователь получает ответ; "
                "комментарии к issue, открытым до окна, не входят."
            ),
            "review": (
                f"Ревью получили {fmt_num(len(review['hours']))} PR, открытых в окне; медиана от создания "
                f"до первого ревью — {fmt_1(st['review_p50'])} ч, p90 — {fmt_1(st['review_p90'])} ч. Исходы: "
                + ", ".join(f"{state} — {fmt_num(count)}" for state, count in review["states"].items())
                + ". Быстрое ревью = короткий цикл обратной связи; доля changes_requested показывает, "
                "сколько работы уходит на доработки."
            ),
            "community": (
                f"Акторов {fmt_num(comm['actors'])}: коммиттеры {fmt_num(roles['committers'])}, участники PR "
                f"{fmt_num(roles['pr_people'])}, пишут в issues {fmt_num(roles['issue_people'])}, только "
                f"смотрят/форкают {fmt_num(roles['audience_only'])} "
                f"({roles['audience_only'] / (comm['actors'] or 1):.0%}). Доля событий от ботов — "
                f"{comm['bot_pct']:.0%}. График отвечает, кто делает продукт и насколько активность "
                "опирается на узкую группу (риск bus factor)."
            ),
            "heatmap": (
                f"Пик активности — {DAY_NAMES[data['peak_dow'] - 1]} {data['peak_hour']}:00 UTC "
                f"({fmt_num(data['peak_count'])} событий); сильнее всего в эту ячейку вносит "
                f"{data['peak_types'][0]['type']} ({fmt_num(data['peak_types'][0]['count'])}). "
                f"На выходные приходится {data['weekend_share']:.0%} событий. Тепловая карта показывает "
                "рабочий пояс ядра команды и часы, когда стоит ожидать ответа; если пик даёт служебный "
                "тип (DeleteEvent/CreateEvent), это автоматика, а не активность людей."
            ),
            "anomaly": (
                f"Медиана — {fmt_num(data['median'])} событий/день; выбросы за пределы медианы ± 3·MAD: "
                + (", ".join(f"{day} ({fmt_num(value)})" for day, value in data["outliers"]) or "нет")
                + f". Пик {fmt_num(top_all)} ({dates[data['totals'].index(top_all)]}) — в "
                f"{top_all / (data['median'] or 1):.1f}× к медиане. График отделяет обычные колебания от "
                "событий, о которых стоит спросить (релиз, анонс, кампания)."
            ),
        }

    def run(self) -> dict:
        """Собрать данные, нарисовать графики, записать HTML; вернуть сводку."""
        s = load_repo(self.spark, self.cfg, self.repo)
        first = s.select("topic").first()
        if first is None:
            window = self.cfg["source"]["window"]
            raise SystemExit(
                f"репозиторий {self.repo} не найден в Silver (окно {window['start']}…{window['end']})"
            )
        self.out.mkdir(parents=True, exist_ok=True)

        act = daily_activity(s)
        dates, matrix = act["dates"], act["matrix"]
        totals = [sum(matrix[cat][i] for cat in CATEGORIES) for i in range(len(dates))]
        grid = heatmap_grid(s)
        rows_heat = collect(s.groupBy(F.dayofweek("event_date").alias("dow"), "event_hour").count())
        peak = max(rows_heat, key=lambda row: row["count"])
        weekend = sum(totals[i] for i in range(len(dates)) if dates[i].weekday() >= 5)
        data = {
            "dates": dates,
            "matrix": matrix,
            "totals": totals,
            "total": int(sum(totals)),
            "stars": stars_series(s, dates),
            "releases": releases(s),
            "flow": pr_flow(s, dates),
            "merge_days": merge_days(s),
            "issue": issue_response(s),
            "review": review_latency(s, self.cfg["source"]["window"]["start"]),
            "community": community(s),
            "grid": grid,
            "closers": pr_closers(s),
            "peak_dow": int(peak["dow"]),
            "peak_hour": int(peak["event_hour"]),
            "peak_count": int(peak["count"]),
            "peak_types": peak_cell_types(s, int(peak["dow"]), int(peak["event_hour"])),
            "weekend_share": weekend / (sum(totals) or 1),
            "last_hour": s.filter(F.col("event_date") == dates[-1]).agg(F.max("event_hour")).first()[0],
        }
        data["stats"] = {
            "md_p50": pctl(data["merge_days"], 0.5),
            "md_p90": pctl(data["merge_days"], 0.9),
            "issue_p50": pctl(data["issue"]["hours"], 0.5),
            "issue_p90": pctl(data["issue"]["hours"], 0.9),
            "review_p50": pctl(data["review"]["hours"], 0.5),
            "review_p90": pctl(data["review"]["hours"], 0.9),
        }
        st = data["stats"]
        charts = {
            "01_activity": lambda: chart_activity(dates, matrix, self.out / "01_activity.png"),
            "02_stars": lambda: chart_stars(
                dates, data["stars"], data["releases"], self.out / "02_stars.png"
            ),
            "03_pr_flow": lambda: chart_pr_flow(dates, data["flow"], self.out / "03_pr_flow.png"),
            "04_pr_life": lambda: chart_hist(
                data["merge_days"],
                "Сколько дней PR живёт от создания до merge",
                "дней (целые дни)",
                "смерженных PR",
                f"n = {len(data['merge_days'])}\nмедиана = {fmt_1(st['md_p50'])} дн.\n"
                f"p90 = {fmt_1(st['md_p90'])} дн.",
                self.out / "04_pr_life.png",
            ),
            "05_issue_sla": lambda: chart_hist(
                data["issue"]["hours"],
                "Время до первого ответа на issue (часы)",
                "часов с открытия issue",
                "issues",
                f"n = {len(data['issue']['hours'])}\nмедиана = {fmt_1(st['issue_p50'])} ч\n"
                f"p90 = {fmt_1(st['issue_p90'])} ч",
                self.out / "05_issue_sla.png",
            ),
            "06_review": lambda: chart_review(data["review"], self.out / "06_review.png"),
            "07_community": lambda: chart_community(
                data["community"], data["total"], self.out / "07_community.png"
            ),
            "08_heatmap": lambda: chart_heatmap(grid, self.out / "08_heatmap.png"),
        }
        paths = {name: maker() for name, maker in charts.items()}
        anomaly = chart_anomaly(dates, totals, self.out / "09_anomaly.png")
        paths["09_anomaly"] = anomaly["path"]
        data["outliers"], data["median"] = anomaly["outliers"], anomaly["median"]

        notes = self.notes(data)
        order = [
            ("01_activity", "Поток активности по категориям событий", "activity"),
            ("02_stars", "Звёзды: новые за день, накопленно и релизы", "stars"),
            ("03_pr_flow", "PR-поток: открытия, закрытия, merge и хвост", "pr_flow"),
            ("04_pr_life", "Сколько времени PR живёт до merge", "pr_life"),
            ("05_issue_sla", "Скорость первого ответа на issues", "issue_sla"),
            ("06_review", "Ревью PR: время до первого ревью и исходы", "review"),
            ("07_community", "Состав сообщества: роли и концентрация активности", "community"),
            ("08_heatmap", "Когда работает репозиторий: день недели × час (UTC)", "heatmap"),
            ("09_anomaly", "Аномалии дневной активности", "anomaly"),
        ]
        blocks = [{"title": title, "text": notes[key], "path": paths[name]} for name, title, key in order]
        window = self.cfg["source"]["window"]
        partial = f" (данные до {data['last_hour']}:00 UTC)" if data["last_hour"] < 23 else ""
        meta = (
            f"тема: {first['topic']} · событий: {fmt_num(data['total'])} · дней: {len(dates)} · "
            f"окно: {window['start']}…{window['end']}{partial} · сформировано: {now_iso()}"
        )
        html_path = self.out / "report.html"
        html_path.write_text(build_html(self.repo, meta, blocks), encoding="utf-8")
        s.unpersist()
        return {"repo": self.repo, "events": data["total"], "charts": len(blocks), "html": str(html_path)}


def parse_args() -> argparse.Namespace:
    """Разобрать аргумент: имя репозитория owner/repo."""
    parser = argparse.ArgumentParser(prog="python -m src.repo_report")
    parser.add_argument("repo")
    return parser.parse_args()


def main() -> int:
    """Сгенерировать отчёт по одному репозиторию из Silver."""
    args = parse_args()
    cfg = load_config("pipeline_config")
    spark = get_spark()
    try:
        result = RepoReport(spark, cfg, args.repo).run()
    finally:
        spark.stop()
    print(result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
