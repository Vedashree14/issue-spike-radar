"""
LLM Summarizer for Developer Ecosystem Issue Spike Radar.

Watches the anomalies table for new spikes, fetches actual issue titles
from normalized_events, calls Groq API to generate a clean plain-text
summary, and writes the result to llm_summaries table.
"""

from __future__ import annotations

import logging
import os
import re
import time

import psycopg2
import psycopg2.extras
import requests

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s - %(message)s",
)
logger = logging.getLogger("llm_summarizer")

POSTGRES_HOST = os.environ.get("POSTGRES_HOST", "postgres")
POSTGRES_DB = os.environ.get("POSTGRES_DB", "issue_radar")
POSTGRES_USER = os.environ.get("POSTGRES_USER", "radar")
POSTGRES_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "radar123")
GROQ_API_KEY = os.environ["GROQ_API_KEY"]
GROQ_MODEL = "llama-3.1-8b-instant"
GROQ_API_URL = "https://api.groq.com/openai/v1/chat/completions"
POLL_INTERVAL_SECS = 30
MAX_TITLES = 10


def get_db_conn():
    return psycopg2.connect(
        host=POSTGRES_HOST,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    )


def fetch_unsummarized_anomalies(conn) -> list[dict]:
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("""
            SELECT a.id, a.scope_id, a.source_type, a.window_start, a.window_end,
                   a.event_count, a.rolling_mean, a.z_score, a.severity, a.detected_at
            FROM anomalies a
            LEFT JOIN llm_summaries s ON s.anomaly_id = a.id
            WHERE s.id IS NULL
            ORDER BY a.detected_at DESC
            LIMIT 5
        """)
        return [dict(row) for row in cur.fetchall()]


def fetch_content_for_repo(conn, scope_id: str) -> list[str]:
    """Fetch actual issue titles and content snippets for a repo."""
    with conn.cursor() as cur:
        # Get issue titles (most informative)
        cur.execute("""
            SELECT DISTINCT title
            FROM normalized_events
            WHERE scope_id = %s
              AND source_type = 'issue'
              AND title IS NOT NULL
              AND TRIM(title) != ''
            ORDER BY title
            LIMIT %s
        """, (scope_id, MAX_TITLES))
        issue_titles = [
            row[0].strip() for row in cur.fetchall()
            if row[0] and len(row[0].strip()) > 5
        ]

        # Get comment snippets if not enough titles
        comment_snippets = []
        if len(issue_titles) < 5:
            cur.execute("""
                SELECT DISTINCT LEFT(normalized_text, 120)
                FROM normalized_events
                WHERE scope_id = %s
                  AND source_type = 'comment'
                  AND normalized_text IS NOT NULL
                  AND TRIM(normalized_text) != ''
                ORDER BY 1
                LIMIT %s
            """, (scope_id, MAX_TITLES - len(issue_titles)))
            comment_snippets = [
                row[0].strip() for row in cur.fetchall()
                if row[0] and len(row[0].strip()) > 10
            ]

        return (issue_titles + comment_snippets)[:MAX_TITLES]


def save_summary(conn, anomaly_id: int, scope_id: str, source_type: str,
                 window_start: str, severity: str, event_count: int,
                 z_score: float, summary: str, sample_titles: str) -> None:
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO llm_summaries
                (anomaly_id, scope_id, source_type, window_start, severity,
                 event_count, z_score, summary, sample_titles)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING
        """, (anomaly_id, scope_id, source_type, window_start, severity,
              event_count, z_score, summary, sample_titles))
    conn.commit()


def clean_text(raw: str) -> str:
    """Remove markdown formatting and clean up whitespace."""
    text = re.sub(r'\*+', '', raw)
    text = re.sub(r'#+\s*', '', text)
    text = re.sub(r'^\s*\d+\.\s+', '', text, flags=re.MULTILINE)
    text = re.sub(r'^\s*[-•]\s+', '', text, flags=re.MULTILINE)
    text = re.sub(r'\n+', ' ', text)
    text = re.sub(r'\s{2,}', ' ', text)
    return text.strip()


def call_groq(prompt: str) -> str:
    headers = {
        "Authorization": f"Bearer {GROQ_API_KEY}",
        "Content-Type": "application/json",
    }
    payload = {
        "model": GROQ_MODEL,
        "messages": [
            {
                "role": "system",
                "content": (
                    "You are a developer analyst writing a brief incident summary. "
                    "Write exactly one short paragraph (2-3 sentences). "
                    "No markdown, no asterisks, no bullet points, no headers, no numbered lists, no bold text. "
                    "Do not use phrases like 'Based on the issues' or 'The specific problem is' or 'As a developer'. "
                    "Just write a direct, natural summary explaining what the issues are about and why activity spiked. "
                    "Sound like a human analyst, not an AI assistant."
                ),
            },
            {"role": "user", "content": prompt},
        ],
        "max_tokens": 150,
        "temperature": 0.4,
    }
    resp = requests.post(GROQ_API_URL, json=payload, headers=headers, timeout=30)
    if not resp.ok:
        logger.error("Groq error: %s", resp.text[:300])
    resp.raise_for_status()
    raw = resp.json()["choices"][0]["message"]["content"]
    return clean_text(raw)


def build_prompt(anomaly: dict, content: list[str]) -> str:
    repo = anomaly["scope_id"]
    source_type = anomaly["source_type"]
    event_count = anomaly["event_count"]
    rolling_mean = round(anomaly["rolling_mean"], 1)
    z_score = round(anomaly["z_score"], 2)
    window_start = str(anomaly["window_start"])[:16]

    type_label = {
        "issue": "new issues",
        "comment": "issue comments",
        "event": "issue events",
    }.get(source_type, source_type)

    clean_content = []
    for t in content:
        if t:
            c = t.replace('"', "'").replace('\n', ' ').replace('\r', ' ').replace('\\', '').strip()
            if len(c) > 5:
                clean_content.append(c[:180])

    titles_text = ""
    if clean_content:
        titles_text = "\n\nIssue titles:\n" + "\n".join(f"- {t}" for t in clean_content[:8])

    return (
        f"{repo} had {event_count} {type_label} at {window_start} "
        f"(z-score {z_score}, normal average is {rolling_mean})."
        f"{titles_text}\n\n"
        f"Write a 2-sentence summary explaining what these issues are about and why activity spiked. "
        f"Plain text only, no formatting."
    )


def process_anomaly(conn, anomaly: dict) -> None:
    repo = anomaly["scope_id"]
    source_type = anomaly["source_type"]
    logger.info("Generating summary for %s / %s (z=%.2f)",
                repo, source_type, anomaly["z_score"])

    content = fetch_content_for_repo(conn, repo)
    prompt = build_prompt(anomaly, content)

    try:
        summary = call_groq(prompt)
        logger.info("Summary for %s: %s", repo, summary[:120])
    except Exception as exc:
        logger.error("Groq failed for %s: %s", repo, exc)
        summary = f"Summary unavailable: {exc}"

    sample_titles_str = " | ".join(content[:5]) if content else ""
    save_summary(
        conn,
        anomaly_id=anomaly["id"],
        scope_id=repo,
        source_type=source_type,
        window_start=anomaly["window_start"],
        severity=anomaly["severity"],
        event_count=anomaly["event_count"],
        z_score=anomaly["z_score"],
        summary=summary,
        sample_titles=sample_titles_str,
    )


def main() -> None:
    logger.info("LLM Summarizer starting. Polling every %ds.", POLL_INTERVAL_SECS)
    conn = None
    while True:
        try:
            if conn is None or conn.closed:
                conn = get_db_conn()
                logger.info("Connected to PostgreSQL.")

            anomalies = fetch_unsummarized_anomalies(conn)
            if anomalies:
                logger.info("Found %d unsummarized anomalies.", len(anomalies))
                for anomaly in anomalies:
                    process_anomaly(conn, anomaly)
                    time.sleep(1)
        except Exception as exc:
            logger.error("Error in main loop: %s", exc)
            if conn:
                try:
                    conn.close()
                except Exception:
                    pass
            conn = None
            time.sleep(10)

        time.sleep(POLL_INTERVAL_SECS)


if __name__ == "__main__":
    main()
