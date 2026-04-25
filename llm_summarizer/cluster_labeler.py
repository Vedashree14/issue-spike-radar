"""
Cluster Labeler — generates short human-readable labels for topic clusters.

Polls the clusters table for clusters without a label, fetches a sample of
member titles/text, calls Groq to produce a 6-10 word label, and writes it back.

Runs as a thread alongside the main LLM summarizer loop.
"""

from __future__ import annotations

import logging
import os
import time

import psycopg2
import psycopg2.extras
import requests

logger = logging.getLogger("cluster_labeler")

GROQ_API_KEY = os.environ["GROQ_API_KEY"]
GROQ_MODEL = "llama-3.1-8b-instant"
GROQ_API_URL = "https://api.groq.com/openai/v1/chat/completions"
POLL_INTERVAL_SECS = 60
BATCH_SIZE = 10  # label this many clusters per cycle


def fetch_unlabeled_clusters(conn) -> list[dict]:
    """Fetch clusters that have enough members but no label yet."""
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("""
            SELECT c.cluster_id, c.source_scope, c.member_count,
                   c.representative_text
            FROM clusters c
            WHERE c.cluster_label IS NULL
              AND c.member_count >= 5
              AND LENGTH(c.representative_text) > 15
              AND c.representative_text NOT SIMILAR TO
                  '%%(labeled|assigned|subscribed|mentioned|unassigned|unlabeled|milestoned|renamed|closed|referenced|unsubscribed|reopened|locked|pinned|satisfied|href)%%'
            ORDER BY c.member_count DESC
            LIMIT %s
        """, (BATCH_SIZE,))
        return [dict(row) for row in cur.fetchall()]


def fetch_member_content(conn, cluster_id: str) -> list[str]:
    """Get up to 8 titles or text snippets from cluster members."""
    with conn.cursor() as cur:
        cur.execute("""
            SELECT DISTINCT
              CASE
                WHEN ne.title IS NOT NULL AND LENGTH(ne.title) > 5 THEN ne.title
                ELSE ne.normalized_text
              END AS content
            FROM cluster_members cm
            JOIN normalized_events ne ON ne.record_id = cm.record_id
            WHERE cm.cluster_id = %s
              AND LENGTH(COALESCE(ne.title, ne.normalized_text)) > 5
              AND COALESCE(ne.title, ne.normalized_text) NOT SIMILAR TO
                  '%%(DISABLED|test_[a-z])%%'
            LIMIT 8
        """, (cluster_id,))
        return [row[0].strip() for row in cur.fetchall() if row[0]]


def generate_label(content: list[str], repo: str) -> str:
    """Call Groq to produce a short cluster label."""
    if not content:
        return None

    items = "\n".join(f"- {c[:100]}" for c in content[:8])
    prompt = (
        f"These are issue titles or comments from the {repo} repository "
        f"that were grouped together because they discuss the same topic:\n\n"
        f"{items}\n\n"
        f"Write a single short label (6-10 words) that describes what this group is about. "
        f"Be specific — name the feature, component, or bug type. "
        f"Examples: 'Copilot Chat crashes in long sessions', "
        f"'XLA compilation failures with tf.Variable', "
        f"'React Compiler memoization and closure bugs'. "
        f"Output only the label, nothing else."
    )

    headers = {
        "Authorization": f"Bearer {GROQ_API_KEY}",
        "Content-Type": "application/json",
    }
    payload = {
        "model": GROQ_MODEL,
        "messages": [
            {"role": "system", "content": "You label GitHub issue clusters with short descriptive phrases. Output only the label, no explanation, no quotes, no punctuation at the end."},
            {"role": "user", "content": prompt},
        ],
        "max_tokens": 30,
        "temperature": 0.2,
    }
    resp = requests.post(GROQ_API_URL, json=payload, headers=headers, timeout=20)
    resp.raise_for_status()
    label = resp.json()["choices"][0]["message"]["content"].strip().strip('"').strip("'")
    # Truncate if too long
    return label[:120] if label else None


def save_label(conn, cluster_id: str, label: str) -> None:
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE clusters SET cluster_label = %s WHERE cluster_id = %s",
            (label, cluster_id)
        )
    conn.commit()


def run_labeler(conn) -> int:
    """Label one batch of clusters. Returns number labeled."""
    clusters = fetch_unlabeled_clusters(conn)
    if not clusters:
        return 0

    labeled = 0
    for cluster in clusters:
        try:
            content = fetch_member_content(conn, cluster["cluster_id"])
            if not content:
                # Mark as labeled with a fallback so we don't retry forever
                save_label(conn, cluster["cluster_id"], None)
                continue

            label = generate_label(content, cluster["source_scope"])
            if label:
                save_label(conn, cluster["cluster_id"], label)
                logger.info("Labeled cluster %s (%s, %d members): %s",
                            cluster["cluster_id"][:8], cluster["source_scope"],
                            cluster["member_count"], label)
                labeled += 1
            time.sleep(0.5)  # rate limit: ~2 calls/sec

        except Exception as exc:
            logger.warning("Failed to label cluster %s: %s",
                           cluster["cluster_id"][:8], exc)

    return labeled


def labeler_loop(get_conn_fn) -> None:
    """Main loop — runs forever, labeling clusters in batches."""
    logger.info("Cluster labeler starting.")
    while True:
        try:
            conn = get_conn_fn()
            total = run_labeler(conn)
            if total > 0:
                logger.info("Labeled %d clusters this cycle.", total)
            conn.close()
        except Exception as exc:
            logger.error("Cluster labeler error: %s", exc)
        time.sleep(POLL_INTERVAL_SECS)
