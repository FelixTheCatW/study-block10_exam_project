"""Gold-витрины §4.5: пять витрин через Spark SQL по temp view silver."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession


def sql_queries() -> dict:
    """SQL пяти витрин: daily_mart, repo_mart, topic_mart, actor_mart, pr_mart."""
    push = "type = 'PushEvent'"
    pr = "type IN ('PullRequestEvent', 'PullRequestReviewEvent', 'PullRequestReviewCommentEvent')"
    issue = "type IN ('IssuesEvent', 'IssueCommentEvent')"
    discussion = "type IN ('IssuesEvent', 'IssueCommentEvent', 'PullRequestReviewEvent')"
    daily = f"""
    SELECT event_date, topic, COUNT(*) AS total_events,
        SUM(CASE WHEN {push} THEN 1 ELSE 0 END) AS push_events,
        SUM(CASE WHEN {pr} THEN 1 ELSE 0 END) AS pr_events,
        SUM(CASE WHEN {issue} THEN 1 ELSE 0 END) AS issue_events,
        SUM(CASE WHEN type = 'WatchEvent' THEN 1 ELSE 0 END) AS watch_events,
        SUM(CASE WHEN type = 'ForkEvent' THEN 1 ELSE 0 END) AS fork_events,
        COUNT(DISTINCT repo_name) AS distinct_repos,
        COUNT(DISTINCT actor_login) AS distinct_actors,
        COALESCE(SUM(payload_size), 0) AS commits_sum
    FROM silver GROUP BY event_date, topic
    """
    repo = f"""
    WITH a AS (
        SELECT repo_name, event_date, COUNT(*) AS total_events,
            SUM(CASE WHEN {push} THEN 1 ELSE 0 END) AS push_events,
            SUM(CASE WHEN {discussion} THEN 1 ELSE 0 END) AS discussion_events,
            SUM(CASE WHEN type = 'PullRequestEvent' AND pr_action = 'opened' THEN 1 ELSE 0 END) AS pr_opened,
            SUM(CASE WHEN type = 'PullRequestEvent' AND pr_action = 'closed' AND pr_merged
                THEN 1 ELSE 0 END) AS pr_merged,
            AVG(CASE WHEN {push} THEN payload_size END) AS avg_commit_size,
            SUM(CASE WHEN type = 'WatchEvent' THEN 1 ELSE 0 END) AS watch_events,
            SUM(CASE WHEN type = 'ForkEvent' THEN 1 ELSE 0 END) AS fork_events,
            COUNT(DISTINCT actor_login) AS distinct_actors
        FROM silver GROUP BY repo_name, event_date
    )
    SELECT /*+ BROADCAST(dr) */ a.repo_name, a.event_date, dr.topic, a.total_events,
        ROUND(a.push_events / a.total_events, 6) AS noise_ratio,
        ROUND(a.discussion_events / a.total_events, 6) AS discussion_ratio,
        a.pr_opened, a.pr_merged,
        CASE WHEN a.pr_opened > 0 THEN ROUND(a.pr_merged / a.pr_opened, 6) END AS merge_rate,
        a.avg_commit_size, a.watch_events, a.fork_events, a.distinct_actors
    FROM a JOIN dim_repo dr ON a.repo_name = dr.repo_name
    """
    topic = """
    WITH rc AS (
        SELECT event_date, topic, repo_name, COUNT(*) AS repo_cnt
        FROM silver GROUP BY event_date, topic, repo_name
    ), top AS (
        SELECT event_date, topic, MAX_BY(repo_name, repo_cnt) AS top_repo
        FROM rc GROUP BY event_date, topic
    ), d AS (
        SELECT event_date, topic, COUNT(*) AS total_events,
            COUNT(DISTINCT repo_name) AS distinct_repos,
            COUNT(DISTINCT actor_login) AS distinct_actors,
            COALESCE(SUM(payload_size), 0) AS commits_sum
        FROM silver GROUP BY event_date, topic
    )
    SELECT d.event_date, d.topic, d.total_events,
        ROUND(d.total_events / SUM(d.total_events) OVER (PARTITION BY d.event_date), 6) AS topic_share,
        top.top_repo, d.distinct_repos, d.distinct_actors, d.commits_sum
    FROM d JOIN top ON d.event_date = top.event_date AND d.topic = top.topic
    """
    actor = f"""
    SELECT actor_login, topic, COUNT(*) AS total_events,
        SUM(CASE WHEN {push} THEN 1 ELSE 0 END) AS push_events,
        SUM(CASE WHEN {pr} THEN 1 ELSE 0 END) AS pr_events,
        SUM(CASE WHEN {issue} THEN 1 ELSE 0 END) AS issue_events,
        RANK() OVER (PARTITION BY topic ORDER BY COUNT(*) DESC) AS rank_in_topic
    FROM silver GROUP BY actor_login, topic
    """
    pr_mart = """
    WITH agg AS (
        SELECT repo_name, pr_number, FIRST(topic) AS topic,
            COALESCE(MIN(pr_created_at), MIN(CASE WHEN pr_action = 'opened' THEN created_at END)) AS opened_at,
            MAX(pr_merged_at) AS merged_at,
            MAX(CASE WHEN pr_merged THEN 1 ELSE 0 END) = 1 AS merged
        FROM silver
        WHERE type IN ('PullRequestEvent', 'PullRequestReviewEvent', 'PullRequestReviewCommentEvent')
            AND pr_number IS NOT NULL
        GROUP BY repo_name, pr_number
    )
    SELECT repo_name, pr_number, topic, opened_at, merged_at, merged,
        DATEDIFF(CAST(merged_at AS DATE), CAST(opened_at AS DATE)) AS merge_days
    FROM agg
    """
    return {
        "daily_mart": daily,
        "repo_mart": repo,
        "topic_mart": topic,
        "actor_mart": actor,
        "pr_mart": pr_mart,
    }


class Marts:
    """Пять Gold-витрин: Parquet в data/gold/<витрина>/."""

    def __init__(self, spark: SparkSession, cfg: dict):
        self.spark = spark
        self.cfg = cfg
        self.gold = Path(cfg["paths"]["gold"])

    def run(self) -> dict:
        """Посчитать витрины, записать Parquet, вернуть число строк каждой."""
        self.spark.read.parquet(self.cfg["paths"]["silver"]).createOrReplaceTempView("silver")
        self.spark.read.parquet(str(self.gold / "dwh" / "dim_repo")).createOrReplaceTempView("dim_repo")
        counts = {}
        for name, query in sql_queries().items():
            df = self.spark.sql(query)
            df.write.mode("overwrite").parquet(str(self.gold / name))
            counts[name] = df.count()
        return counts
