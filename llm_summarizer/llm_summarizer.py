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
                   a.event_count, a.rolling_mean, a.z_score, a.severity, a.detected_at,
                   a.cluster_context
            FROM anomalies a
            LEFT JOIN llm_summaries s ON s.anomaly_id = a.id
            WHERE s.id IS NULL
            ORDER BY a.detected_at DESC
            LIMIT 5
        """)
        return [dict(row) for row in cur.fetchall()]


def fetch_content_for_window(conn, scope_id: str, source_type: str,
                             window_start: str, window_end: str) -> list[str]:
    """
    Fetch issue titles and text snippets from the SPIKE WINDOW specifically.
    This ensures the LLM explains what the spiking records were actually about,
    not random content from the repo's entire history.
    """
    with conn.cursor() as cur:
        # For issues: get titles from the spike window
        cur.execute("""
            SELECT DISTINCT title
            FROM normalized_events
            WHERE scope_id = %s
              AND created_at >= %s::timestamptz
              AND created_at <= %s::timestamptz
              AND source_type = 'issue'
              AND title IS NOT NULL
              AND TRIM(title) != ''
            ORDER BY title
            LIMIT %s
        """, (scope_id, window_start, window_end, MAX_TITLES))
        titles = [r[0].strip() for r in cur.fetchall() if r[0] and len(r[0].strip()) > 5]

        # For comments/events: get normalized text snippets from the spike window
        if len(titles) < 5:
            cur.execute("""
                SELECT DISTINCT LEFT(normalized_text, 150)
                FROM normalized_events
                WHERE scope_id = %s
                  AND created_at >= %s::timestamptz
                  AND created_at <= %s::timestamptz
                  AND source_type = %s
                  AND normalized_text IS NOT NULL
                  AND LENGTH(normalized_text) > 20
                ORDER BY 1
                LIMIT %s
            """, (scope_id, window_start, window_end, source_type, MAX_TITLES - len(titles)))
            snippets = [r[0].strip() for r in cur.fetchall() if r[0]]
            titles = (titles + snippets)[:MAX_TITLES]

        # If still empty (window too narrow), fall back to recent repo titles
        if not titles:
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
            titles = [r[0].strip() for r in cur.fetchall() if r[0] and len(r[0].strip()) > 5]

        return titles[:MAX_TITLES]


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
                    "You are a senior software engineer reviewing a GitHub activity spike. "
                    "Write exactly 2 sentences. First sentence: what the issues/comments are about "
                    "(be specific — name the feature, bug, or component). "
                    "Second sentence: why this likely caused a spike in activity. "
                    "Do not mention z-scores, statistics, or numbers. "
                    "Do not use phrases like 'based on', 'it appears', 'suggests that', 'likely due to'. "
                    "Be direct and specific. Plain text only."
                ),
            },
            {"role": "user", "content": prompt},
        ],
        "max_tokens": 120,
        "temperature": 0.3,
    }
    resp = requests.post(GROQ_API_URL, json=payload, headers=headers, timeout=30)
    if not resp.ok:
        logger.error("Groq error: %s", resp.text[:300])
    resp.raise_for_status()
    raw = resp.json()["choices"][0]["message"]["content"]
    return clean_text(raw)


def build_prompt(anomaly: dict, content: list[str]) -> str:
    repo = anomaly["scope_id"].split("/")[1]  # just the repo name, not org/repo
    source_type = anomaly["source_type"]
    event_count = anomaly["event_count"]
    mean = round(anomaly["rolling_mean"], 1)
    window_start = str(anomaly["window_start"])[:16].replace("T", " ")

    type_label = {
        "issue": "new issues were filed",
        "comment": "issue comments were posted",
        "event": "issue events occurred",
    }.get(source_type, source_type)

    content_lines = []
    for t in content:
        if t:
            c = t.replace('"', "'").replace('\n', ' ').strip()
            if len(c) > 5:
                content_lines.append(c[:200])

    content_section = ""
    if content_lines:
        content_section = "\n\nSample content from this spike:\n" + \
                          "\n".join(f"- {t}" for t in content_lines[:8])

    return (
        f"At {window_start}, {event_count} {type_label} on {repo} "
        f"(normal is about {mean} per window).{content_section}\n\n"
        f"What were these about and why did activity spike?"
    )


def process_anomaly(conn, anomaly: dict) -> None:
    repo = anomaly["scope_id"]
    source_type = anomaly["source_type"]
    logger.info("Generating summary for %s / %s (z=%.2f)",
                repo, source_type, anomaly["z_score"])

    # Fetch content from the spike window specifically, not the whole repo
    content = fetch_content_for_window(
        conn, repo, source_type,
        anomaly["window_start"], anomaly["window_end"]
    )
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

    # Start cluster labeler in a background thread
    import threading
    from cluster_labeler import labeler_loop
    labeler_thread = threading.Thread(
        target=labeler_loop,
        args=(get_db_conn,),
        daemon=True,
        name="cluster-labeler"
    )
    labeler_thread.start()
    logger.info("Cluster labeler thread started.")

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
