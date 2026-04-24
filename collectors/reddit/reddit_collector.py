"""
Reddit Collector for the Developer Ecosystem Issue Spike Radar pipeline.

Collects posts and comments from 6 hardcoded subreddits using Reddit's OAuth2
API and publishes raw JSON payloads to Kafka topics.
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

from shared.models import RedditComment, RedditPost
from shared.utils import RateLimiter, get_kafka_producer, retry_with_backoff

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s — %(message)s",
)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

SUBREDDITS = [
    "programming", "webdev", "devops",
    "learnprogramming", "Python", "opensource",
]

REDDIT_API_BASE = "https://oauth.reddit.com"
REDDIT_AUTH_URL = "https://www.reddit.com/api/v1/access_token"
MAX_POSTS_PER_SUBREDDIT = 1000

TOPIC_POSTS = "reddit_posts_raw"
TOPIC_COMMENTS = "reddit_comments_raw"

# Module-level token cache: (access_token, expires_at)
_token_cache: tuple[str, float] | None = None


# ---------------------------------------------------------------------------
# OAuth2 authentication
# ---------------------------------------------------------------------------


def get_access_token(
    client_id: str,
    client_secret: str,
    username: str,
    password: str,
    user_agent: str,
) -> tuple[str, float]:
    """
    Obtain a Reddit OAuth2 access token via the password flow.

    Returns:
        (access_token, expires_at_timestamp)
    """
    def _request() -> tuple[str, float]:
        resp = requests.post(
            REDDIT_AUTH_URL,
            auth=(client_id, client_secret),
            data={
                "grant_type": "password",
                "username": username,
                "password": password,
            },
            headers={"User-Agent": user_agent},
            timeout=30,
        )
        resp.raise_for_status()
        data = resp.json()
        token = data["access_token"]
        expires_in = data.get("expires_in", 3600)
        expires_at = time.time() + expires_in - 60  # 60s buffer
        return token, expires_at

    return retry_with_backoff(_request)


# ---------------------------------------------------------------------------
# Collection functions
# ---------------------------------------------------------------------------


def collect_posts(
    session: requests.Session,
    subreddit: str,
    rate_limiter: RateLimiter,
) -> Iterator[dict]:
    """
    Yield raw post dicts from r/{subreddit}/new, up to MAX_POSTS_PER_SUBREDDIT.

    Uses Listing Cursor (after parameter) pagination only — never page numbers.
    """
    collected = 0
    after: str | None = None

    while collected < MAX_POSTS_PER_SUBREDDIT:
        params: dict = {"limit": 100, "raw_json": 1}
        if after:
            params["after"] = after

        url = f"{REDDIT_API_BASE}/r/{subreddit}/new"

        rate_limiter.acquire()
        response: requests.Response = retry_with_backoff(
            lambda u=url, p=params: session.get(u, params=p, timeout=30)
        )
        response.raise_for_status()

        data = response.json().get("data", {})
        children = data.get("children", [])

        if not children:
            break

        for child in children:
            yield child["data"]
            collected += 1
            if collected >= MAX_POSTS_PER_SUBREDDIT:
                break

        after = data.get("after")
        if not after:
            break

    logger.info("Collected %d posts from r/%s", collected, subreddit)


def flatten_comment_tree(comments_data: list, depth: int = 0) -> Iterator[dict]:
    """
    Recursively walk a Reddit comment tree and yield t1 comment data dicts.

    For 'more' kind items, yields a special dict with kind='more' and
    children IDs so the caller can call expand_morechildren.
    """
    for item in comments_data:
        kind = item.get("kind")
        item_data = item.get("data", {})

        if kind == "t1":
            yield item_data
            # Recurse into replies
            replies = item_data.get("replies")
            if replies and isinstance(replies, dict):
                reply_children = replies.get("data", {}).get("children", [])
                yield from flatten_comment_tree(reply_children, depth + 1)
        elif kind == "more":
            children_ids = item_data.get("children", [])
            if children_ids:
                # Signal to caller that morechildren expansion is needed
                yield {"_kind": "more", "_children": children_ids}


def expand_morechildren(
    session: requests.Session,
    link_id: str,
    children: list[str],
    rate_limiter: RateLimiter,
) -> Iterator[dict]:
    """
    Expand a 'more' node by calling the morechildren API.

    Best-effort: logs and returns empty on failure.
    """
    if not children:
        return

    children_str = ",".join(children[:100])  # API limit
    url = f"{REDDIT_API_BASE}/api/morechildren"
    params = {"link_id": link_id, "children": children_str, "raw_json": 1}

    try:
        rate_limiter.acquire()
        response: requests.Response = retry_with_backoff(
            lambda u=url, p=params: session.get(u, params=p, timeout=30),
            max_retries=2,
        )
        response.raise_for_status()
        things = response.json().get("json", {}).get("data", {}).get("things", [])
        for thing in things:
            if thing.get("kind") == "t1":
                yield thing["data"]
    except Exception as exc:
        logger.warning("expand_morechildren failed for link_id=%s: %s", link_id, exc)


def collect_comments(
    session: requests.Session,
    subreddit: str,
    post_id: str,
    rate_limiter: RateLimiter,
) -> Iterator[dict]:
    """
    Yield flat comment dicts for a given post.

    Fetches /r/{subreddit}/comments/{post_id} and recursively flattens the
    comment tree, expanding 'more' nodes via expand_morechildren.
    """
    url = f"{REDDIT_API_BASE}/r/{subreddit}/comments/{post_id}"
    params = {"raw_json": 1, "limit": 500, "depth": 10}

    rate_limiter.acquire()
    response: requests.Response = retry_with_backoff(
        lambda u=url, p=params: session.get(u, params=p, timeout=30)
    )
    response.raise_for_status()

    listings = response.json()
    if not isinstance(listings, list) or len(listings) < 2:
        return

    # listings[0] = post listing, listings[1] = comments listing
    comments_listing = listings[1]
    children = comments_listing.get("data", {}).get("children", [])

    link_id = f"t3_{post_id}"

    for item in flatten_comment_tree(children):
        if item.get("_kind") == "more":
            # Expand morechildren best-effort
            yield from expand_morechildren(
                session, link_id, item["_children"], rate_limiter
            )
        else:
            yield item


# ---------------------------------------------------------------------------
# Kafka publishing
# ---------------------------------------------------------------------------


def publish_to_kafka(producer, topic: str, record_id: str, payload: dict) -> None:
    """Serialize *payload* to JSON and produce it to *topic*."""
    payload["_pipeline_ts"] = datetime.now(timezone.utc).isoformat()
    json_bytes = json.dumps(payload, default=str).encode("utf-8")
    producer.produce(topic, key=str(record_id), value=json_bytes)
    producer.poll(0)


# ---------------------------------------------------------------------------
# Main collection loop
# ---------------------------------------------------------------------------


def run_collection(
    session: requests.Session,
    producer,
    rate_limiter: RateLimiter,
) -> None:
    """Iterate over all subreddits, collect posts and comments, publish to Kafka."""
    for subreddit in SUBREDDITS:
        logger.info("Starting collection for r/%s", subreddit)
        post_count = 0
        comment_count = 0

        try:
            for raw_post in collect_posts(session, subreddit, rate_limiter):
                post = RedditPost(
                    subreddit=subreddit,
                    post_id=raw_post.get("id") or "",
                    title=raw_post.get("title") or "",
                    body=raw_post.get("selftext") or "",
                    author=raw_post.get("author") or "",
                    created_utc=float(raw_post.get("created_utc") or 0),
                    score=int(raw_post.get("score") or 0),
                    num_comments=int(raw_post.get("num_comments") or 0),
                    permalink=raw_post.get("permalink") or "",
                    raw_json=raw_post,
                )
                publish_to_kafka(producer, TOPIC_POSTS, post.post_id, post.to_dict())
                post_count += 1

                # Collect comments for this post
                for raw_comment in collect_comments(
                    session, subreddit, post.post_id, rate_limiter
                ):
                    comment = RedditComment(
                        subreddit=subreddit,
                        post_id=post.post_id,
                        comment_id=raw_comment.get("id") or "",
                        parent_id=raw_comment.get("parent_id") or "",
                        body=raw_comment.get("body") or "",
                        author=raw_comment.get("author") or "",
                        created_utc=float(raw_comment.get("created_utc") or 0),
                        score=int(raw_comment.get("score") or 0),
                        raw_json=raw_comment,
                    )
                    publish_to_kafka(
                        producer, TOPIC_COMMENTS, comment.comment_id, comment.to_dict()
                    )
                    comment_count += 1

            producer.flush()
            logger.info(
                "Finished r/%s — posts: %d, comments: %d",
                subreddit,
                post_count,
                comment_count,
            )

        except Exception:
            logger.exception("Error collecting data for r/%s — skipping.", subreddit)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def main() -> None:
    global _token_cache

    # Honour the ENABLE_REDDIT feature flag — exit cleanly if disabled
    if os.environ.get("ENABLE_REDDIT", "false").lower() != "true":
        logger.info(
            "ENABLE_REDDIT is not set to 'true' — Reddit collection is disabled. "
            "Set ENABLE_REDDIT=true and restart this service to enable it."
        )
        return

    client_id = os.environ["REDDIT_CLIENT_ID"]
    client_secret = os.environ["REDDIT_CLIENT_SECRET"]
    username = os.environ["REDDIT_USERNAME"]
    password = os.environ["REDDIT_PASSWORD"]
    user_agent = os.environ["REDDIT_USER_AGENT"]
    kafka_bootstrap = os.environ["KAFKA_BOOTSTRAP_SERVERS"]

    producer = get_kafka_producer(kafka_bootstrap)
    rate_limiter = RateLimiter(100, 60)

    session = requests.Session()

    while True:
        # Refresh token if missing or expired
        if _token_cache is None or time.time() >= _token_cache[1]:
            logger.info("Obtaining Reddit access token.")
            token, expires_at = get_access_token(
                client_id, client_secret, username, password, user_agent
            )
            _token_cache = (token, expires_at)
            session.headers.update(
                {
                    "Authorization": f"Bearer {token}",
                    "User-Agent": user_agent,
                }
            )

        logger.info("Starting full Reddit collection run.")
        run_collection(session, producer, rate_limiter)
        logger.info("Full collection run complete. Sleeping 1 hour.")
        time.sleep(3600)


if __name__ == "__main__":
    main()
