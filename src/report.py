"""BI-отчёт §10.8–10.9: автономный bi_report.html, dashboard_spec.json, business_insights.json, report_config.json."""

from __future__ import annotations

import base64
import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from .config import repo_slug
from .metrics import ENGAGEMENT_TYPES, ratio

CSS = (
    "body{font-family:Arial,sans-serif;margin:24px;color:#222}h1{font-size:22px}"
    ".cards{display:flex;gap:12px;flex-wrap:wrap}.card{border:1px solid #ccc;border-radius:8px;"
    "padding:12px;min-width:190px}.card b{font-size:20px}"
    "table{border-collapse:collapse;margin-bottom:12px}td,th{border:1px solid #ddd;padding:4px 8px;font-size:13px}"
    "figure{}"
)

DASHBOARD_SPEC = {
    "cards": [
        {"id": "events", "title": "Events"},
        {"id": "development_pulse", "title": "Development Pulse", "chart": "area"},
        {"id": "community_engagement", "title": "Community Engagement", "chart": "donut"},
        {"id": "contributor_breadth", "title": "Contributor Breadth", "chart": "sparkline"},
    ],
    "charts": ["heatmap", "pareto", "slope", "funnel"],
    "tables": ["topics", "repos"],
    "filters": ["topic", "repo"],
    "topic_momentum": "DoD (окно 35 дней, D5)",
}


class Report:
    """Собирает автономный HTML-отчёт с KPI-карточками, таблицами, PNG и insights."""

    def __init__(self, spark: SparkSession, cfg: dict):
        self.spark = spark
        self.cfg = cfg
        self.paths = {key: Path(value) for key, value in cfg["paths"].items()}

    def filtered(self, conf: dict):
        """Silver, отфильтрованный по topic/repo из report_config.json."""
        s = self.spark.read.parquet(str(self.paths["silver"]))
        if conf["topic"]:
            s = s.filter(F.col("topic") == conf["topic"])
        if conf["repo"]:
            s = s.filter(F.col("repo_name") == conf["repo"])
        return s

    def cards(self, s) -> dict:
        """KPI-карточки по срезу: события, дни, Development Pulse, Engagement, Breadth, Noise, Commit Size."""
        days = s.select("event_date").distinct().count()
        a = s.agg(
            F.count("*").alias("events"),
            F.count_distinct("actor_login").alias("actors"),
            F.coalesce(F.sum(F.when(F.col("type") == "PushEvent", F.col("payload_size"))), F.lit(0)).alias(
                "commits"
            ),
            F.sum(F.when(F.col("type").isin(ENGAGEMENT_TYPES), 1).otherwise(0)).alias("engagement"),
            F.sum(F.when(F.col("type") == "PushEvent", 1).otherwise(0)).alias("push_events"),
            F.avg(F.when(F.col("type") == "PushEvent", F.col("payload_size"))).alias("commit_size"),
        ).first()
        events = a["events"]
        return {
            "events": events,
            "days": days,
            "development_pulse": round(a["commits"] / days, 4) if days else None,
            "community_engagement": ratio(a["engagement"], events),
            "contributor_breadth": round(a["actors"] / (events / 1000), 4) if events else None,
            "noise_ratio": ratio(a["push_events"], events),
            "commit_size_avg": a["commit_size"],
        }

    def insights(self, cards: dict, topics: list, baseline: dict) -> list[str]:
        """Короткие выводы только из посчитанных чисел."""
        out = [
            (
                f"Срез: {cards['events']} событий за {cards['days']} дн.; Development Pulse = "
                f"{cards['development_pulse']} коммитов/день."
            )
        ]
        if topics:
            lead = topics[0]
            out.append(
                f"Лидирующая тема: {lead['topic']} — {lead['count']} событий "
                f"({lead['count'] / (cards['events'] or 1):.1%})."
            )
        signature = baseline.get("signature", {})
        if signature.get("noise_ratio") is not None:
            out.append(
                f"Noise ratio (PushEvent) = {signature['noise_ratio']:.2%}; "
                f"средний commit size = {signature['commit_size_avg']}."
            )
        if signature.get("pr_merge_rate") is not None:
            out.append(
                f"PR merge rate = {signature['pr_merge_rate']:.2%}; медианный merge = "
                f"{signature['pr_merge_velocity_median_days']} дн."
            )
        momentum = baseline.get("kpi", {}).get("topic_momentum") or {}
        if momentum:
            parts = ", ".join(
                f"{topic}: {value:+.1%}" if value is not None else f"{topic}: n/a"
                for topic, value in momentum.items()
            )
            out.append(f"Topic Momentum (DoD, последний день): {parts}.")
        return out

    def table_html(self, title: str, headers: list[str], rows: list[tuple]) -> str:
        """HTML-таблица с заголовком."""
        head = "".join(f"<th>{header}</th>" for header in headers)
        body = "".join("<tr>" + "".join(f"<td>{cell}</td>" for cell in row) + "</tr>" for row in rows)
        return f"<h3>{title}</h3><table><tr>{head}</tr>{body}</table>"

    def repo_href(self, repo: str) -> str:
        """Относительная ссылка на отчёт по репозиторию из общего отчёта."""
        base = self.cfg["paths"].get("repo_report")
        if base:
            rel = Path(base).relative_to(self.paths["reports"]).as_posix()
            return f"{rel}/report.html"
        return f"repos/{repo_slug(repo)}/report.html"

    def charts_html(self, reports: Path) -> str:
        """PNG из reports/charts встроить в HTML base64 (отчёт без внешних файлов)."""
        parts = []
        for path in sorted((reports / "charts").glob("*.png")):
            data = base64.b64encode(path.read_bytes()).decode()
            parts.append(
                f'<figure><img src="data:image/png;base64,{data}"><figcaption>{path.stem}</figcaption></figure>'
            )
        return "".join(parts)

    def run(self) -> dict:
        """Собрать HTML-отчёт, dashboard_spec.json, business_insights.json по report_config.json."""
        reports = self.paths["reports"]
        reports.mkdir(parents=True, exist_ok=True)
        conf_path = reports / "report_config.json"
        if not conf_path.exists():
            conf = {"period": self.cfg["source"]["window"], "topic": None, "repo": None}
            conf_path.write_text(json.dumps(conf, ensure_ascii=False, indent=2), encoding="utf-8")
        conf = json.loads(conf_path.read_text(encoding="utf-8"))
        s = self.filtered(conf)
        cards = self.cards(s)
        topics = s.groupBy("topic").count().orderBy(F.desc("count")).collect()
        repos = s.groupBy("repo_name").count().orderBy(F.desc("count")).collect()
        baseline = json.loads((reports / "baseline_kpi.json").read_text(encoding="utf-8"))
        insights = self.insights(cards, topics, baseline)

        cards_html = "".join(
            f'<div class="card"><div>{key}</div><b>{value}</b></div>' for key, value in cards.items()
        )
        repo_rows = [
            (
                f'<a href="{self.repo_href(row["repo_name"])}">{row["repo_name"]}</a>',
                row["count"],
                f'<a href="https://github.com/{row["repo_name"]}">GitHub</a>',
            )
            for row in repos
        ]
        tables = self.table_html(
            "Темы", ["topic", "events"], [(row["topic"], row["count"]) for row in topics]
        ) + self.table_html(f"Репозитории анализа ({len(repos)})", ["repo", "events", "github"], repo_rows)
        insights_html = "".join(f"<li>{text}</li>" for text in insights)
        head = (
            f"<h1>BI report: GH Archive {conf['period']['start']} … {conf['period']['end']}</h1>"
            f"<p>Фильтр: topic={conf['topic']}, repo={conf['repo']}</p>"
        )
        html = (
            "<!doctype html><html lang='ru'><head><meta charset='utf-8'><title>GH Archive BI</title>"
            f"<style>{CSS}</style></head><body>{head}"
            f"<h2>KPI-карточки</h2><div class='cards'>{cards_html}</div>"
            f"<h2>Таблицы</h2>{tables}"
            f"<h2>Инсайты</h2><ul>{insights_html}</ul>"
            f"<h2>Графики</h2>{self.charts_html(reports)}</body></html>"
        )
        (reports / "bi_report.html").write_text(html, encoding="utf-8")
        (reports / "dashboard_spec.json").write_text(
            json.dumps(DASHBOARD_SPEC, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        (reports / "business_insights.json").write_text(
            json.dumps(insights, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        return {"events": cards["events"], "html": str(reports / "bi_report.html"), "insights": len(insights)}
