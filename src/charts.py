"""PNG-графики §8.3 по Silver: heatmap, Pareto, slope тем, воронка участия."""

from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

DOW = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"]


def save(fig, path: str) -> None:
    """Сохранить график в PNG и закрыть фигуру."""
    fig.tight_layout()
    fig.savefig(path, dpi=110)
    plt.close(fig)


def heatmap(s, path: str) -> None:
    """Heatmap «день недели × час»."""
    grid = [[0] * 24 for _ in range(8)]
    for row in s.groupBy(F.dayofweek("event_date").alias("dow"), "event_hour").count().collect():
        grid[row["dow"]][row["event_hour"]] = row["count"]
    fig, ax = plt.subplots(figsize=(10, 3.6))
    image = ax.imshow(grid[1:], aspect="auto", cmap="viridis")
    ax.set_yticks(range(7), DOW)
    ax.set_xticks(range(0, 24, 2))
    ax.set_xlabel("hour")
    ax.set_title("Events: day of week x hour")
    fig.colorbar(image, ax=ax)
    save(fig, path)


def pareto(s, path: str) -> None:
    """Pareto: топ-20 акторов столбцами и накопленная доля линией."""
    rows = s.groupBy("actor_login").count().orderBy(F.desc("count")).limit(20).collect()
    total = s.count() or 1
    names = [row["actor_login"] for row in rows]
    counts = [row["count"] for row in rows]
    cumulative, acc = [], 0
    for count in counts:
        acc += count
        cumulative.append(acc / total)
    fig, ax = plt.subplots(figsize=(10, 4))
    ax.bar(range(len(names)), counts)
    ax.set_xticks(range(len(names)), names, rotation=75, ha="right", fontsize=7)
    ax2 = ax.twinx()
    ax2.plot(range(len(names)), cumulative, color="tab:red", marker=".")
    ax2.set_ylim(0, 1)
    ax.set_title("Pareto: top-20 actors and cumulative share")
    save(fig, path)


def slope(s, path: str) -> None:
    """Slope-график: доля темы по дням (Topic Momentum)."""
    by_day: dict = {}
    for row in s.groupBy("event_date", "topic").count().collect():
        by_day.setdefault(row["event_date"], {})[row["topic"]] = row["count"]
    days = sorted(by_day)
    fig, ax = plt.subplots(figsize=(10, 4))
    for topic in sorted({topic for day in days for topic in by_day[day]}):
        values = [by_day[day].get(topic, 0) / sum(by_day[day].values()) for day in days]
        ax.plot(days, values, marker=".", label=topic)
    ax.set_title("Topic share by day")
    ax.legend(fontsize=8)
    ax.tick_params(axis="x", rotation=60, labelsize=7)
    save(fig, path)


def funnel(s, path: str) -> None:
    """Воронка участия: Watch → Fork → PR opened → PR merged."""
    a = s.agg(
        F.sum(F.when(F.col("type") == "WatchEvent", 1).otherwise(0)).alias("watch"),
        F.sum(F.when(F.col("type") == "ForkEvent", 1).otherwise(0)).alias("fork"),
        F.sum(
            F.when((F.col("type") == "PullRequestEvent") & (F.col("pr_action") == "opened"), 1).otherwise(0)
        ).alias("opened"),
        F.sum(
            F.when(
                (F.col("type") == "PullRequestEvent") & (F.col("pr_action") == "closed") & F.col("pr_merged"),
                1,
            ).otherwise(0)
        ).alias("merged"),
    ).first()
    labels = ["Watch", "Fork", "PR opened", "PR merged"]
    values = [a["watch"], a["fork"], a["opened"], a["merged"]][::-1]
    fig, ax = plt.subplots(figsize=(7, 3.2))
    ax.barh(labels[::-1], values, color="tab:blue")
    ax.set_title("Participation funnel")
    for index, value in enumerate(values):
        ax.text(value, index, f" {value}", va="center")
    save(fig, path)


class Charts:
    """Четыре PNG-графика в reports/charts/."""

    def __init__(self, spark: SparkSession, cfg: dict):
        self.spark = spark
        self.cfg = cfg
        self.out = Path(cfg["paths"]["reports"]) / "charts"

    def run(self) -> dict:
        """Построить графики по Silver и вернуть {имя: путь PNG}."""
        self.out.mkdir(parents=True, exist_ok=True)
        s = self.spark.read.parquet(self.cfg["paths"]["silver"])
        makers = {"heatmap": heatmap, "pareto": pareto, "slope": slope, "funnel": funnel}
        paths = {}
        for name, maker in makers.items():
            path = self.out / f"{name}.png"
            maker(s, str(path))
            paths[name] = str(path)
        return paths
