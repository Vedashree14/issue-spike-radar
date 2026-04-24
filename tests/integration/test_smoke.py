"""
Smoke tests for the Developer Ecosystem Issue Spike Radar project.

Verifies project structure and configuration without requiring running services.
All tests use pure file/YAML/JSON parsing only.

Requirements: 3.2, 7.3, 9.1, 9.2, 9.3, 9.4, 10.1–10.7
"""

from __future__ import annotations

import ast
import json
import re
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).parent.parent.parent

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _load_compose() -> dict:
    return yaml.safe_load((ROOT / "docker-compose.yml").read_text())


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

def test_docker_compose_has_runtime_services():
    """Verify all required runtime services exist with correct images."""
    compose = _load_compose()
    services = compose["services"]

    runtime_services = {
        name for name in services if name != "kafka-init"
    }

    required = {
        "kafka", "postgres", "grafana",
        "github_collector", "reddit_collector", "spark_processor",
    }
    assert required.issubset(runtime_services), (
        f"Missing required services: {required - runtime_services}"
    )

    assert services["kafka"]["image"] == "apache/kafka:4.1.2"
    assert services["postgres"]["image"] == "postgres:16"
    assert services["grafana"]["image"] == "grafana/grafana:latest"


def test_kafka_topics_declared_in_compose():
    """Verify all 8 Kafka topics are declared with correct retention settings."""
    compose = _load_compose()
    command: str = compose["services"]["kafka-init"]["command"]

    expected_topics = [
        "github_issues_raw",
        "github_comments_raw",
        "github_events_raw",
        "reddit_posts_raw",
        "reddit_comments_raw",
        "normalized_events",
        "processed_clusters",
        "alert_events",
    ]
    for topic in expected_topics:
        assert topic in command, f"Topic '{topic}' not found in kafka-init command"

    raw_topics = [
        "github_issues_raw",
        "github_comments_raw",
        "github_events_raw",
        "reddit_posts_raw",
        "reddit_comments_raw",
    ]
    long_retention_topics = ["normalized_events", "processed_clusters", "alert_events"]

    # Build a per-topic retention map from the command lines
    # Each line looks like: --topic <name> ... --config retention.ms=<value>
    topic_retention: dict[str, str] = {}
    for line in command.splitlines():
        line = line.strip().rstrip("&&").strip()
        topic_match = re.search(r"--topic\s+(\S+)", line)
        retention_match = re.search(r"retention\.ms=(\d+)", line)
        if topic_match and retention_match:
            topic_retention[topic_match.group(1)] = retention_match.group(1)

    for topic in raw_topics:
        assert topic_retention.get(topic) == "86400000", (
            f"Expected retention.ms=86400000 for raw topic '{topic}', "
            f"got {topic_retention.get(topic)!r}"
        )

    for topic in long_retention_topics:
        assert topic_retention.get(topic) == "604800000", (
            f"Expected retention.ms=604800000 for topic '{topic}', "
            f"got {topic_retention.get(topic)!r}"
        )


def test_postgres_schema_has_6_tables():
    """Verify db/schema.sql contains CREATE TABLE statements for all 6 tables."""
    schema_sql = (ROOT / "db" / "schema.sql").read_text()

    expected_tables = [
        "raw_events",
        "normalized_events",
        "clusters",
        "cluster_members",
        "anomalies",
        "source_metrics",
    ]
    for table in expected_tables:
        pattern = rf"CREATE TABLE\s+(?:IF NOT EXISTS\s+)?{re.escape(table)}\b"
        assert re.search(pattern, schema_sql, re.IGNORECASE), (
            f"CREATE TABLE for '{table}' not found in db/schema.sql"
        )


def test_grafana_datasource_yaml_is_valid():
    """Verify Grafana datasource YAML is valid and points to the correct database."""
    ds_path = ROOT / "grafana" / "provisioning" / "datasources" / "postgres.yml"
    config = yaml.safe_load(ds_path.read_text())

    datasources = config.get("datasources", [])
    assert datasources, "No datasources defined in postgres.yml"

    postgres_ds = next(
        (ds for ds in datasources if ds.get("type") in ("postgres", "grafana-postgresql-datasource")), None
    )
    assert postgres_ds is not None, "No datasource of type 'postgres' or 'grafana-postgresql-datasource' found"

    url: str = postgres_ds.get("url", "")
    assert "postgres:5432" in url, (
        f"Expected url to contain 'postgres:5432', got {url!r}"
    )

    assert postgres_ds.get("database") == "issue_radar", (
        f"Expected database='issue_radar', got {postgres_ds.get('database')!r}"
    )


def test_required_project_files_exist():
    """Verify all required project files are present."""
    required_files = [
        "docker-compose.yml",
        ".env.example",
        "db/init.sql",
        "db/schema.sql",
        "collectors/github/github_collector.py",
        "collectors/github/Dockerfile",
        "collectors/github/requirements.txt",
        "collectors/reddit/reddit_collector.py",
        "collectors/reddit/Dockerfile",
        "collectors/reddit/requirements.txt",
        "spark/stream_processor.py",
        "spark/Dockerfile",
        "spark/requirements.txt",
        "shared/utils.py",
        "shared/models.py",
        "grafana/provisioning/datasources/postgres.yml",
        "grafana/provisioning/dashboards/spike_radar.json",
        "grafana/provisioning/dashboards/dashboards.yml",
    ]
    missing = [f for f in required_files if not (ROOT / f).is_file()]
    assert not missing, f"Missing required files: {missing}"


def test_github_collector_has_12_repos():
    """Verify REPOS list in github_collector.py has exactly 12 entries."""
    source = (ROOT / "collectors" / "github" / "github_collector.py").read_text()
    tree = ast.parse(source)

    repos_value = None
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Assign)
            and any(
                isinstance(t, ast.Name) and t.id == "REPOS"
                for t in node.targets
            )
        ):
            repos_value = node.value
            break

    assert repos_value is not None, "REPOS constant not found in github_collector.py"
    assert isinstance(repos_value, ast.List), "REPOS is not a list literal"

    repos = [elt.s for elt in repos_value.elts if isinstance(elt, ast.Constant)]
    assert len(repos) == 12, f"Expected 12 repos, got {len(repos)}: {repos}"

    expected_repos = [
        "microsoft/vscode",
        "kubernetes/kubernetes",
        "tensorflow/tensorflow",
        "pandas-dev/pandas",
        "nodejs/node",
        "facebook/react",
        "vercel/next.js",
        "django/django",
        "numpy/numpy",
        "pytorch/pytorch",
        "grafana/grafana",
        "apache/spark",
    ]
    for repo in expected_repos:
        assert repo in repos, f"Expected repo '{repo}' not found in REPOS"


def test_reddit_collector_has_6_subreddits():
    """Verify SUBREDDITS list in reddit_collector.py has exactly 6 entries."""
    source = (ROOT / "collectors" / "reddit" / "reddit_collector.py").read_text()
    tree = ast.parse(source)

    subreddits_value = None
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Assign)
            and any(
                isinstance(t, ast.Name) and t.id == "SUBREDDITS"
                for t in node.targets
            )
        ):
            subreddits_value = node.value
            break

    assert subreddits_value is not None, "SUBREDDITS constant not found in reddit_collector.py"
    assert isinstance(subreddits_value, ast.List), "SUBREDDITS is not a list literal"

    subreddits = [elt.s for elt in subreddits_value.elts if isinstance(elt, ast.Constant)]
    assert len(subreddits) == 6, f"Expected 6 subreddits, got {len(subreddits)}: {subreddits}"

    expected_subreddits = [
        "programming", "webdev", "devops",
        "learnprogramming", "Python", "opensource",
    ]
    for sub in expected_subreddits:
        assert sub in subreddits, f"Expected subreddit '{sub}' not found in SUBREDDITS"


def test_grafana_dashboard_has_panels():
    """Verify Grafana dashboard JSON has the required panels."""
    dashboard_path = ROOT / "grafana" / "provisioning" / "dashboards" / "spike_radar.json"
    dashboard = json.loads(dashboard_path.read_text())

    panels = dashboard.get("panels", [])
    assert len(panels) >= 6, f"Expected at least 6 panels, got {len(panels)}"

    panel_titles = {p["title"] for p in panels}
    required_titles = [
        "Raw Events",
        "Spike Alerts",
        "Events Over Time",
        "Spike Alert Feed",
    ]
    for title in required_titles:
        matched = any(title in pt for pt in panel_titles)
        assert matched, (
            f"Panel containing '{title}' not found. Available: {panel_titles}"
        )
