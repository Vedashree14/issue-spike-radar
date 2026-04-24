"""
GitHub Collector for the Developer Ecosystem Issue Spike Radar pipeline.

Collects issues, comments, and events from 12 hardcoded GitHub repositories
and publishes raw JSON payloads to Kafka topics.
"""

from __future__ import annotations

import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from typing import Iterator

import requests

# Allow importing shared utilities when running inside the container
sys.path.insert(0, "/app")

from shared.models import GitHubComment, GitHubEvent, GitHubIssue
from shared.utils import get_kafka_producer, retry_with_backoff

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s — %(message)s",
)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

REPOS = [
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

GITHUB_API_BASE = "https://api.github.com"
MAX_ISSUES_PER_REPO = 500

TOPIC_ISSUES = "github_issues_raw"
TOPIC_COMMENTS = "github_comments_raw"
TOPIC_EVENTS = "github_events_raw"


# ---------------------------------------------------------------------------
# Rate-limit helpers
# ---------------------------------------------------------------------------


def _check_rate_limit(response: requests.Response) -> None:
    """Sleep until the rate-limit window resets if remaining calls are low."""
    remaining = response.headers.get("X-RateLimit-Remaining")
    reset = response.headers.get("X-RateLimit-Reset")
    if remaining is not None and int(remaining) <= 10 and reset is not None:
        sleep_secs = max(0, int(reset) - int(time.time())) + 1
        logger.warning(
            "GitHub rate limit low (%s remaining). Sleeping %ds until reset.",
            remaining,
            sleep_secs,
        )
        time.sleep(sleep_secs)


# ---------------------------------------------------------------------------
# Collection functions
# ---------------------------------------------------------------------------


def collect_issues(session: requests.Session, repo: str) -> Iterator[dict]:
    """
    Yield raw GitHub issue dicts for *repo*, excluding pull requests.

    Paginates with per_page=100 and stops after 500 issues or an empty page.
    """
    collected = 0
    page = 1
    while collected < MAX_ISSUES_PER_REPO:
        url = f"{GITHUB_API_BASE}/repos/{repo}/issues"
        params = {"state": "all", "per_page": 100, "page": page}

        response: requests.Response = retry_with_backoff(
            lambda u=url, p=params: session.get(u, params=p, timeout=30)
        )
        response.raise_for_status()
        _check_rate_limit(response)

        items = response.json()
        if not items:
            break

        for item in items:
            if item.get("pull_request") is not None:
                continue
            yield item
            collected += 1
            if collected >= MAX_ISSUES_PER_REPO:
                break

        page += 1

    logger.info("Collected %d issues from %s", collected, repo)


def collect_comments(
    session: requests.Session, repo: str, issue_number: int
) -> Iterator[dict]:
    """Yield all comment dicts for a given issue, paginating until empty.
    Stops at page 100 to respect GitHub's API pagination hard limit.
    """
    page = 1
    while page <= 100:
        url = f"{GITHUB_API_BASE}/repos/{repo}/issues/{issue_number}/comments"
        params = {"per_page": 100, "page": page}

        response: requests.Response = retry_with_backoff(
            lambda u=url, p=params: session.get(u, params=p, timeout=30)
        )
        response.raise_for_status()
        _check_rate_limit(response)

        items = response.json()
        if not items:
            break

        yield from items
        page += 1


def collect_events(
    session: requests.Session, repo: str, issue_number: int
) -> Iterator[dict]:
    """Yield all event dicts for a given issue, paginating until empty.
    Stops at page 100 to respect GitHub's API pagination hard limit.
    """
    page = 1
    while page <= 100:
        url = f"{GITHUB_API_BASE}/repos/{repo}/issues/{issue_number}/events"
        params = {"per_page": 100, "page": page}

        response: requests.Response = retry_with_backoff(
            lambda u=url, p=params: session.get(u, params=p, timeout=30)
        )
        response.raise_for_status()
        _check_rate_limit(response)

        items = response.json()
        if not items:
            break

        yield from items
        page += 1


# ---------------------------------------------------------------------------
# Kafka publishing
# ---------------------------------------------------------------------------


def publish_to_kafka(producer, topic: str, record_id: str | int, payload: dict) -> None:
    """Serialize *payload* to JSON and produce it to *topic*."""
    payload["_pipeline_ts"] = datetime.now(timezone.utc).isoformat()
    json_bytes = json.dumps(payload, default=str).encode("utf-8")
    producer.produce(topic, key=str(record_id), value=json_bytes)
    producer.poll(0)


# ---------------------------------------------------------------------------
# Main collection loop
# ---------------------------------------------------------------------------


def run_collection(session: requests.Session, producer) -> None:
    """Iterate over all repos, collect data, and publish to Kafka."""
    for repo in REPOS:
        logger.info("Starting collection for repo: %s", repo)
        issue_count = 0
        comment_count = 0
        event_count = 0

        try:
            for raw_issue in collect_issues(session, repo):
                # Validate / map to dataclass
                issue = GitHubIssue(
                    repo_full_name=repo,
                    issue_id=raw_issue["id"],
                    issue_number=raw_issue["number"],
                    title=raw_issue.get("title") or "",
                    body=raw_issue.get("body") or "",
                    state=raw_issue.get("state") or "",
                    created_at=raw_issue.get("created_at") or "",
                    updated_at=raw_issue.get("updated_at") or "",
                    closed_at=raw_issue.get("closed_at"),
                    labels=raw_issue.get("labels") or [],
                    comments_count=raw_issue.get("comments") or 0,
                    is_pull_request=False,
                    raw_json=raw_issue,
                )
                publish_to_kafka(producer, TOPIC_ISSUES, issue.issue_id, issue.to_dict())
                issue_count += 1

                issue_number = raw_issue["number"]

                # Collect comments for this issue
                for raw_comment in collect_comments(session, repo, issue_number):
                    comment = GitHubComment(
                        repo_full_name=repo,
                        issue_number=issue_number,
                        comment_id=raw_comment["id"],
                        issue_url=raw_comment.get("issue_url") or "",
                        body=raw_comment.get("body") or "",
                        author=(raw_comment.get("user") or {}).get("login") or "",
                        created_at=raw_comment.get("created_at") or "",
                        updated_at=raw_comment.get("updated_at") or "",
                        raw_json=raw_comment,
                    )
                    publish_to_kafka(
                        producer, TOPIC_COMMENTS, comment.comment_id, comment.to_dict()
                    )
                    comment_count += 1

                # Collect events for this issue
                for raw_event in collect_events(session, repo, issue_number):
                    event = GitHubEvent(
                        repo_full_name=repo,
                        issue_number=issue_number,
                        event_type=raw_event.get("event") or "",
                        actor=(raw_event.get("actor") or {}).get("login") or "",
                        created_at=raw_event.get("created_at") or "",
                        commit_id=raw_event.get("commit_id"),
                        raw_json=raw_event,
                    )
                    publish_to_kafka(
                        producer, TOPIC_EVENTS, raw_event["id"], event.to_dict()
                    )
                    event_count += 1

            producer.flush()
            logger.info(
                "Finished %s — issues: %d, comments: %d, events: %d",
                repo,
                issue_count,
                comment_count,
                event_count,
            )

        except Exception:
            logger.exception("Error collecting data for repo %s — skipping.", repo)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def main() -> None:
    github_token = os.environ["GITHUB_TOKEN"]
    kafka_bootstrap = os.environ["KAFKA_BOOTSTRAP_SERVERS"]

    session = requests.Session()
    session.headers.update(
        {
            "Authorization": f"Bearer {github_token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
        }
    )

    producer = get_kafka_producer(kafka_bootstrap)

    while True:
        logger.info("Starting full collection run.")
        run_collection(session, producer)
        logger.info("Full collection run complete. Sleeping 1 hour.")
        time.sleep(3600)


if __name__ == "__main__":
    main()
