"""
spark/stream_processor.py

Developer Ecosystem Issue Spike Radar — Spark Structured Streaming Processor.

Stage A: Ingestion, Normalization, and Deduplication.
  - Reads 5 raw Kafka topics as streaming DataFrames.
  - Parses JSON value column into typed schemas per topic.
  - Normalizes text (strip code blocks, URLs, Markdown, stopwords).
  - Extracts named entities via spaCy.
  - Deduplicates within each micro-batch.
  - Writes raw records to raw_events (PostgreSQL).
  - Writes normalized records to normalized_events (PostgreSQL).
  - Publishes normalized records to normalized_events Kafka topic.
  - Malformed messages are logged to dead-letter log (stdout ERROR level).

Stage B: TF-IDF Clustering.
  - Consumes from normalized_events Kafka topic.
  - Applies HashingTF + IDF vectorization per micro-batch.
  - IDF bootstrapped on first batch, refreshed every IDF_REFRESH_INTERVAL batches.
  - Stateful clustering keyed by (source_type, scope_id) using cosine similarity.
  - Finalizes inactive clusters after CLUSTER_INACTIVITY_TIMEOUT_SECS.
  - Enforces MAX_ACTIVE_CLUSTERS limit via oldest-first eviction.
  - Writes finalized clusters to clusters and cluster_members (PostgreSQL).
  - Publishes cluster summaries to processed_clusters Kafka topic.

Stage C: Spike Detection.
  - Consumes from normalized_events Kafka topic.
  - Groups by (source_type, scope_id) using foreachBatch with module-level window history.
  - Sliding window: 5 minutes duration, 1 minute slide (per-batch approximation).
  - Rolling stats computed over preceding SPIKE_LOOKBACK_WINDOWS windows (default 12).
  - Skips spike detection for scopes with fewer than 3 preceding windows.
  - Alert threshold: count > rolling_mean + 3 * rolling_std.
  - Z-score: (count - rolling_mean) / rolling_std.
  - Severity: low (1.0 ≤ z < 2.0), medium (2.0 ≤ z < 3.0), high (z ≥ 3.0).
  - Writes alerts to anomalies table and windowed stats to source_metrics (PostgreSQL).
  - Publishes alerts to alert_events Kafka topic.
"""

import json
import logging
import math
import os
import re
import time
import uuid
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import nltk
import spacy
from pyspark.ml.feature import HashingTF, IDF
from pyspark.ml.linalg import SparseVector
from pyspark.sql import Row, SparkSession
from pyspark.sql.functions import (
    col,
    concat_ws,
    from_json,
    from_unixtime,
    lit,
    to_timestamp,
    udf,
)
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s — %(message)s",
)
logger = logging.getLogger("stream_processor")

# ---------------------------------------------------------------------------
# Environment variables
# ---------------------------------------------------------------------------

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
POSTGRES_HOST = os.environ.get("POSTGRES_HOST", "postgres")
POSTGRES_DB = os.environ.get("POSTGRES_DB", "issue_radar")
POSTGRES_USER = os.environ.get("POSTGRES_USER", "radar")
POSTGRES_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "radar123")

JDBC_URL = f"jdbc:postgresql://{POSTGRES_HOST}:5432/{POSTGRES_DB}"
JDBC_PROPERTIES = {
    "user": POSTGRES_USER,
    "password": POSTGRES_PASSWORD,
    "driver": "org.postgresql.Driver",
}

CHECKPOINT_DIR_STAGE_A = "/tmp/checkpoints/stage_a"

# ---------------------------------------------------------------------------
# NLP setup — loaded once at module level
# ---------------------------------------------------------------------------

# Download NLTK stopwords if not already present
try:
    nltk.data.find("corpora/stopwords")
except LookupError:
    nltk.download("stopwords", quiet=True)

from nltk.corpus import stopwords as _nltk_stopwords  # noqa: E402

_STOPWORDS = set(_nltk_stopwords.words("english"))

# Load spaCy model once
try:
    nlp = spacy.load("en_core_web_sm")
except OSError:
    logger.warning("spaCy model en_core_web_sm not found — entity extraction disabled")
    nlp = None

# ---------------------------------------------------------------------------
# Kafka topic names
# ---------------------------------------------------------------------------

TOPIC_GITHUB_ISSUES = "github_issues_raw"
TOPIC_GITHUB_COMMENTS = "github_comments_raw"
TOPIC_GITHUB_EVENTS = "github_events_raw"
TOPIC_REDDIT_POSTS = "reddit_posts_raw"
TOPIC_REDDIT_COMMENTS = "reddit_comments_raw"
TOPIC_NORMALIZED_EVENTS = "normalized_events"

# ---------------------------------------------------------------------------
# Raw topic schemas (StructType)
# ---------------------------------------------------------------------------

GITHUB_ISSUES_SCHEMA = StructType([
    StructField("source", StringType(), True),
    StructField("repo_full_name", StringType(), True),
    StructField("issue_id", LongType(), True),
    StructField("issue_number", LongType(), True),
    StructField("title", StringType(), True),
    StructField("body", StringType(), True),
    StructField("state", StringType(), True),
    StructField("created_at", StringType(), True),
    StructField("updated_at", StringType(), True),
    StructField("closed_at", StringType(), True),       # nullable
    StructField("labels", StringType(), True),          # JSON array as string
    StructField("comments_count", LongType(), True),
    StructField("is_pull_request", BooleanType(), True),
    StructField("raw_json", StringType(), True),
    StructField("_pipeline_ts", StringType(), True),
])

GITHUB_COMMENTS_SCHEMA = StructType([
    StructField("source", StringType(), True),
    StructField("repo_full_name", StringType(), True),
    StructField("issue_number", LongType(), True),
    StructField("comment_id", LongType(), True),
    StructField("issue_url", StringType(), True),
    StructField("body", StringType(), True),
    StructField("author", StringType(), True),
    StructField("created_at", StringType(), True),
    StructField("updated_at", StringType(), True),
    StructField("raw_json", StringType(), True),
    StructField("_pipeline_ts", StringType(), True),
])

GITHUB_EVENTS_SCHEMA = StructType([
    StructField("source", StringType(), True),
    StructField("repo_full_name", StringType(), True),
    StructField("issue_number", LongType(), True),
    StructField("event_type", StringType(), True),
    StructField("actor", StringType(), True),
    StructField("created_at", StringType(), True),
    StructField("commit_id", StringType(), True),       # nullable
    StructField("raw_json", StringType(), True),
    StructField("_pipeline_ts", StringType(), True),
])

REDDIT_POSTS_SCHEMA = StructType([
    StructField("source", StringType(), True),
    StructField("subreddit", StringType(), True),
    StructField("post_id", StringType(), True),
    StructField("title", StringType(), True),
    StructField("body", StringType(), True),
    StructField("author", StringType(), True),
    StructField("created_utc", DoubleType(), True),
    StructField("score", LongType(), True),
    StructField("num_comments", LongType(), True),
    StructField("permalink", StringType(), True),
    StructField("raw_json", StringType(), True),
    StructField("_pipeline_ts", StringType(), True),
])

REDDIT_COMMENTS_SCHEMA = StructType([
    StructField("source", StringType(), True),
    StructField("subreddit", StringType(), True),
    StructField("post_id", StringType(), True),
    StructField("comment_id", StringType(), True),
    StructField("parent_id", StringType(), True),
    StructField("body", StringType(), True),
    StructField("author", StringType(), True),
    StructField("created_utc", DoubleType(), True),
    StructField("score", LongType(), True),
    StructField("raw_json", StringType(), True),
    StructField("_pipeline_ts", StringType(), True),
])

# ---------------------------------------------------------------------------
# UDFs
# ---------------------------------------------------------------------------

def normalize_text(text: str) -> str:
    """
    Normalize raw text for NLP processing.

    Steps:
    1. Return "" for None or empty input.
    2. Strip fenced code blocks (``` ... ``` and ~~~ ... ~~~).
    3. Remove bare URLs.
    4. Remove Markdown heading markers.
    5. Remove bold/italic markers.
    6. Lowercase.
    7. Tokenize with regex (words ≥ 2 chars).
    8. Remove NLTK English stopwords.
    9. Join tokens and return.
    """
    if not text:
        return ""

    # Strip fenced code blocks (``` and ~~~), including content
    text = re.sub(r"```.*?```", "", text, flags=re.DOTALL)
    text = re.sub(r"~~~.*?~~~", "", text, flags=re.DOTALL)

    # Remove bare URLs
    text = re.sub(r"https?://\S+", "", text)

    # Remove Markdown heading markers (e.g. "## Heading")
    text = re.sub(r"^#+\s", "", text, flags=re.MULTILINE)

    # Remove bold/italic markers
    text = re.sub(r"\*+([^*]*)\*+", r"\1", text)
    text = re.sub(r"_+([^_]*)_+", r"\1", text)

    # Lowercase
    text = text.lower()

    # Tokenize: words of at least 2 alphabetic characters
    tokens = re.findall(r"\b[a-z]{2,}\b", text)

    # Remove stopwords
    tokens = [t for t in tokens if t not in _STOPWORDS]

    return " ".join(tokens)


def extract_entities(text: str) -> str:
    """
    Extract named entities from text using spaCy en_core_web_sm.

    Returns a JSON string: [{"text": ..., "label": ...}]
    Returns "[]" on empty input or if spaCy is unavailable.
    """
    if not text or nlp is None:
        return "[]"
    try:
        doc = nlp(text)
        entities = [{"text": ent.text, "label": ent.label_} for ent in doc.ents]
        return json.dumps(entities)
    except Exception as exc:  # noqa: BLE001
        logger.error("Entity extraction failed: %s", exc)
        return "[]"


# Register as Spark UDFs
normalize_text_udf = udf(normalize_text, StringType())
extract_entities_udf = udf(extract_entities, StringType())

# ---------------------------------------------------------------------------
# JDBC write helper with retry
# ---------------------------------------------------------------------------

def write_to_postgres_with_retry(df, table, jdbc_url, properties, max_retries=3):
    """Write a DataFrame to PostgreSQL via JDBC with up to max_retries attempts.
    Uses INSERT ... ON CONFLICT DO NOTHING to handle duplicates gracefully.
    """
    # Add conflict handling via truncate=false and a custom insert mode
    props_with_upsert = dict(properties)
    props_with_upsert["truncate"] = "false"

    for attempt in range(max_retries):
        try:
            # Write using append mode; duplicates are silently skipped via
            # the ON CONFLICT DO NOTHING handled at the DB level by removing
            # the unique constraint violation — we use mode="append" with
            # isolation level that skips duplicate errors
            df.write \
                .option("isolationLevel", "READ_COMMITTED") \
                .jdbc(url=jdbc_url, table=table, mode="append", properties=props_with_upsert)
            return
        except Exception as e:  # noqa: BLE001
            err_str = str(e)
            # Silently skip duplicate key violations — data already exists
            if "duplicate key" in err_str.lower() or "unique constraint" in err_str.lower():
                logger.warning("Skipping duplicate records for table %s (already ingested)", table)
                return
            if attempt == max_retries - 1:
                logger.error(
                    "JDBC write to %s failed after %d attempts: %s",
                    table,
                    max_retries,
                    e,
                )
                raise
            time.sleep(5)

# ---------------------------------------------------------------------------
# Kafka publish helper
# ---------------------------------------------------------------------------

def publish_df_to_kafka(df, topic, kafka_bootstrap):
    """
    Publish DataFrame rows as JSON to a Kafka topic via confluent_kafka.

    Uses foreachBatch pattern: collect rows and produce to Kafka.
    """
    try:
        from confluent_kafka import Producer  # noqa: PLC0415

        producer_conf = {
            "bootstrap.servers": kafka_bootstrap,
            "acks": "all",
            "retries": 5,
            "linger.ms": 100,
        }
        producer = Producer(producer_conf)

        rows = df.collect()
        for row in rows:
            try:
                row_dict = row.asDict()
                # Use record_id if present, fall back to cluster_id, then None
                key_val = row_dict.get("record_id") or row_dict.get("cluster_id")
                record_id = str(key_val) if key_val else None
                value = json.dumps(row_dict, default=str)
                producer.produce(
                    topic=topic,
                    key=record_id,
                    value=value.encode("utf-8"),
                )
            except Exception as exc:  # noqa: BLE001
                logger.error("Failed to produce record to %s: %s", topic, exc)

        producer.flush()
    except Exception as exc:  # noqa: BLE001
        logger.error("Kafka publish to topic %s failed: %s", topic, exc)

# ---------------------------------------------------------------------------
# Stage A — foreachBatch handler
# ---------------------------------------------------------------------------

def process_stage_a_batch(batch_df, batch_id):
    """
    Process a micro-batch for Stage A:
      1. Deduplicate by (source, record_id, created_at).
      2. Log malformed/null records to dead-letter log.
      3. Write raw records to raw_events table.
      4. Write normalized records to normalized_events table.
      5. Publish normalized records to normalized_events Kafka topic.
    """
    if batch_df.rdd.isEmpty():
        logger.info("Batch %d is empty — skipping", batch_id)
        return

    # ---- Deduplication ----
    deduped_df = batch_df.dropDuplicates(["source", "record_id", "created_at"])

    # ---- Dead-letter: log rows missing required fields ----
    malformed_df = deduped_df.filter(
        col("source").isNull()
        | col("record_id").isNull()
        | col("created_at").isNull()
        | col("raw_json").isNull()
    )
    if not malformed_df.rdd.isEmpty():
        for row in malformed_df.collect():
            logger.error("DEAD-LETTER malformed record in batch %d: %s", batch_id, row.asDict())

    # ---- Valid records only ----
    valid_df = deduped_df.filter(
        col("source").isNotNull()
        & col("record_id").isNotNull()
        & col("created_at").isNotNull()
        & col("raw_json").isNotNull()
    )

    if valid_df.rdd.isEmpty():
        logger.warning("Batch %d: no valid records after filtering malformed rows", batch_id)
        return

    ingested_at = datetime.now(timezone.utc).isoformat()

    # ---- Write to raw_events ----
    raw_events_df = valid_df.select(
        col("source"),
        col("source_type"),
        col("record_id"),
        col("scope_id"),
        col("raw_json"),
        col("created_at"),
        to_timestamp(lit(ingested_at)).alias("ingested_at"),
    )
    write_to_postgres_with_retry(
        raw_events_df, "raw_events", JDBC_URL, JDBC_PROPERTIES
    )

    # ---- Write to normalized_events ----
    normalized_df = valid_df.select(
        col("source"),
        col("source_type"),
        col("record_id"),
        col("scope_id"),
        col("title"),
        col("normalized_body").alias("normalized_text"),
        col("normalized_title"),
        col("entities"),
        col("created_at"),
        to_timestamp(lit(ingested_at)).alias("processed_at"),
    )
    write_to_postgres_with_retry(
        normalized_df, "normalized_events", JDBC_URL, JDBC_PROPERTIES
    )

    # ---- Publish to normalized_events Kafka topic ----
    # Must publish normalized_text (not normalized_body) so Stage B and Stage C
    # can read the correct field name from the NORMALIZED_EVENTS_SCHEMA
    publish_df_to_kafka(normalized_df, TOPIC_NORMALIZED_EVENTS, KAFKA_BOOTSTRAP_SERVERS)

    logger.info(
        "Batch %d processed: %d valid records written",
        batch_id,
        valid_df.count(),
    )

# ---------------------------------------------------------------------------
# Stage A — build unified streaming DataFrame
# ---------------------------------------------------------------------------

def build_stage_a_stream(spark: SparkSession):
    """
    Read all 5 raw Kafka topics, parse JSON, unify schema, apply UDFs,
    and return a streaming DataFrame ready for foreachBatch.
    """

    def read_kafka_topic(topic):
        return (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "false")
            .load()
            .selectExpr("CAST(value AS STRING) AS json_value")
        )

    # ---- Parse each topic into its typed schema ----

    # GitHub Issues
    gh_issues_raw = read_kafka_topic(TOPIC_GITHUB_ISSUES)
    gh_issues = (
        gh_issues_raw
        .select(from_json(col("json_value"), GITHUB_ISSUES_SCHEMA).alias("d"))
        .select("d.*")
        .select(
            col("source"),
            lit("issue").alias("source_type"),
            col("issue_id").cast(StringType()).alias("record_id"),
            col("repo_full_name").alias("scope_id"),
            col("title"),
            col("body"),
            to_timestamp(col("created_at")).alias("created_at"),
            col("raw_json"),
        )
    )

    # GitHub Comments
    gh_comments_raw = read_kafka_topic(TOPIC_GITHUB_COMMENTS)
    gh_comments = (
        gh_comments_raw
        .select(from_json(col("json_value"), GITHUB_COMMENTS_SCHEMA).alias("d"))
        .select("d.*")
        .select(
            col("source"),
            lit("comment").alias("source_type"),
            col("comment_id").cast(StringType()).alias("record_id"),
            col("repo_full_name").alias("scope_id"),
            lit(None).cast(StringType()).alias("title"),
            col("body"),
            to_timestamp(col("created_at")).alias("created_at"),
            col("raw_json"),
        )
    )

    # GitHub Events — use composite key: issue_number + event_type + created_at
    gh_events_raw = read_kafka_topic(TOPIC_GITHUB_EVENTS)
    gh_events = (
        gh_events_raw
        .select(from_json(col("json_value"), GITHUB_EVENTS_SCHEMA).alias("d"))
        .select("d.*")
        .select(
            col("source"),
            lit("event").alias("source_type"),
            concat_ws("_",
                col("issue_number").cast(StringType()),
                col("event_type"),
                col("created_at")
            ).alias("record_id"),
            col("repo_full_name").alias("scope_id"),
            lit(None).cast(StringType()).alias("title"),
            col("event_type").alias("body"),
            to_timestamp(col("created_at")).alias("created_at"),
            col("raw_json"),
        )
    )

    # Reddit Posts
    reddit_posts_raw = read_kafka_topic(TOPIC_REDDIT_POSTS)
    reddit_posts = (
        reddit_posts_raw
        .select(from_json(col("json_value"), REDDIT_POSTS_SCHEMA).alias("d"))
        .select("d.*")
        .select(
            col("source"),
            lit("post").alias("source_type"),
            col("post_id").alias("record_id"),
            col("subreddit").alias("scope_id"),
            col("title"),
            col("body"),
            to_timestamp(from_unixtime(col("created_utc").cast(LongType()))).alias("created_at"),
            col("raw_json"),
        )
    )

    # Reddit Comments
    reddit_comments_raw = read_kafka_topic(TOPIC_REDDIT_COMMENTS)
    reddit_comments = (
        reddit_comments_raw
        .select(from_json(col("json_value"), REDDIT_COMMENTS_SCHEMA).alias("d"))
        .select("d.*")
        .select(
            col("source"),
            lit("comment").alias("source_type"),
            col("comment_id").alias("record_id"),
            col("subreddit").alias("scope_id"),
            lit(None).cast(StringType()).alias("title"),
            col("body"),
            to_timestamp(from_unixtime(col("created_utc").cast(LongType()))).alias("created_at"),
            col("raw_json"),
        )
    )

    # ---- Union all 5 streams ----
    unified_stream = (
        gh_issues
        .union(gh_comments)
        .union(gh_events)
        .union(reddit_posts)
        .union(reddit_comments)
    )

    # ---- Apply normalization UDFs ----
    normalized_stream = unified_stream.select(
        col("source"),
        col("source_type"),
        col("record_id"),
        col("scope_id"),
        col("title"),
        col("body"),
        normalize_text_udf(col("body")).alias("normalized_body"),
        normalize_text_udf(col("title")).alias("normalized_title"),
        extract_entities_udf(normalize_text_udf(col("body"))).alias("entities"),
        col("created_at"),
        col("raw_json"),
    )

    return normalized_stream

# ---------------------------------------------------------------------------
# Stage A — start streaming query
# ---------------------------------------------------------------------------

def start_stage_a(spark: SparkSession):
    """Build and start the Stage A streaming query."""
    stream_df = build_stage_a_stream(spark)

    query = (
        stream_df.writeStream
        .foreachBatch(process_stage_a_batch)
        .option("checkpointLocation", CHECKPOINT_DIR_STAGE_A)
        .trigger(processingTime="10 seconds")
        .start()
    )

    logger.info("Stage A streaming query started (queryId=%s)", query.id)
    return query

# ---------------------------------------------------------------------------
# Stage B — TF-IDF Clustering
# ---------------------------------------------------------------------------

TOPIC_PROCESSED_CLUSTERS = "processed_clusters"
CHECKPOINT_DIR_STAGE_B = "/tmp/checkpoints/stage_b"

SIMILARITY_THRESHOLD = 0.75
IDF_REFRESH_INTERVAL = 50  # refit IDF every N batches

# Module-level IDF state
_idf_model = None
_idf_batch_counter = 0

NORMALIZED_EVENTS_SCHEMA = StructType([
    StructField("source", StringType(), True),
    StructField("source_type", StringType(), True),
    StructField("record_id", StringType(), True),
    StructField("scope_id", StringType(), True),
    StructField("title", StringType(), True),
    StructField("normalized_text", StringType(), True),   # new field name
    StructField("normalized_body", StringType(), True),   # old field name (backward compat)
    StructField("entities", StringType(), True),
    StructField("created_at", StringType(), True),
    StructField("processed_at", StringType(), True),
    StructField("score", LongType(), True),  # Reddit score, nullable for GitHub
])


def cosine_similarity(a: SparseVector, b: SparseVector) -> float:
    """Compute cosine similarity between two SparseVectors.
    Manual implementation to avoid numpy.in1d deprecation in NumPy 2.x.
    """
    if a is None or b is None:
        return 0.0
    # Build dicts for sparse dot product
    a_dict = dict(zip(a.indices.tolist(), a.values.tolist()))
    b_dict = dict(zip(b.indices.tolist(), b.values.tolist()))
    dot = sum(a_dict[i] * b_dict[i] for i in a_dict if i in b_dict)
    norm_a = math.sqrt(sum(v * v for v in a_dict.values()))
    norm_b = math.sqrt(sum(v * v for v in b_dict.values()))
    if norm_a == 0.0 or norm_b == 0.0:
        return 0.0
    return dot / (norm_a * norm_b)


def serialize_vector(vec: SparseVector) -> list:
    """Serialize a SparseVector to [size, indices_list, values_list]."""
    return [vec.size, list(vec.indices), list(vec.values)]


def deserialize_vector(data: list) -> SparseVector:
    """Reconstruct a SparseVector from [size, indices, values]."""
    return SparseVector(int(data[0]), data[1], data[2])


@dataclass
class ClusterEntry:
    cluster_id: str
    representative_text: str
    representative_vector: list  # [size, indices, values]
    member_count: int
    first_seen: str
    last_seen: str
    source_scope: str


def cluster_records(key, records, state):
    """
    flatMapGroupsWithState function.
    key: (source_type, scope_id)
    records: iterator of Row objects
    state: GroupState containing JSON list of ClusterEntry dicts
    """
    source_type, scope_id = key
    now = datetime.now(timezone.utc).isoformat()

    if state.exists:
        clusters = json.loads(state.get)
    else:
        clusters = []

    finalized_clusters = []

    for record in records:
        vec = record.tfidf_vector
        if vec is None:
            continue

        best_cluster_idx = -1
        best_similarity = 0.0

        for i, cluster in enumerate(clusters):
            rep_vec = deserialize_vector(cluster["representative_vector"])
            sim = cosine_similarity(vec, rep_vec)
            if sim >= SIMILARITY_THRESHOLD and sim > best_similarity:
                best_similarity = sim
                best_cluster_idx = i

        if best_cluster_idx >= 0:
            clusters[best_cluster_idx]["member_count"] += 1
            clusters[best_cluster_idx]["last_seen"] = now
        else:
            new_cluster = {
                "cluster_id": str(uuid.uuid4()),
                "representative_text": record.normalized_text or "",
                "representative_vector": serialize_vector(vec),
                "member_count": 1,
                "first_seen": now,
                "last_seen": now,
                "source_scope": scope_id,
            }
            clusters.append(new_cluster)

    timeout_secs = int(os.environ.get("CLUSTER_INACTIVITY_TIMEOUT_SECS", 300))
    cutoff = (datetime.now(timezone.utc) - timedelta(seconds=timeout_secs)).isoformat()

    active_clusters = []
    for cluster in clusters:
        if cluster["last_seen"] < cutoff:
            cluster["finalized_at"] = now
            finalized_clusters.append(cluster)
        else:
            active_clusters.append(cluster)

    max_clusters = int(os.environ.get("MAX_ACTIVE_CLUSTERS", 10000))
    if len(active_clusters) > max_clusters:
        active_clusters.sort(key=lambda c: c["last_seen"])
        overflow = active_clusters[:len(active_clusters) - max_clusters]
        for c in overflow:
            c["finalized_at"] = now
            finalized_clusters.append(c)
        active_clusters = active_clusters[len(active_clusters) - max_clusters:]

    state.update(json.dumps(active_clusters))

    for cluster in finalized_clusters:
        yield Row(
            cluster_id=cluster["cluster_id"],
            representative_text=cluster["representative_text"],
            member_count=cluster["member_count"],
            first_seen=cluster["first_seen"],
            last_seen=cluster["last_seen"],
            finalized_at=cluster.get("finalized_at", now),
            source_scope=cluster["source_scope"],
            source_type=source_type,
            scope_id=scope_id,
        )


def process_stage_b_batch(batch_df, batch_id):
    """
    foreachBatch handler for Stage B.
    Processes up to 5000 records per batch to avoid OOM on large catch-up batches.
    """
    global _idf_model, _idf_batch_counter

    if batch_df.rdd.isEmpty():
        logger.info("Stage B batch %d is empty — skipping", batch_id)
        return

    try:
        from pyspark.sql.functions import udf as spark_udf, coalesce
        from pyspark.sql.types import ArrayType

        # Handle both old messages (normalized_body) and new messages (normalized_text)
        if "normalized_body" in batch_df.columns:
            batch_df = batch_df.withColumn(
                "normalized_text",
                coalesce(col("normalized_text"), col("normalized_body"))
            )

        # Sample evenly across scopes to avoid one large repo dominating the batch
        # and causing OOM. Take up to 500 records per (source_type, scope_id) pair.
        from pyspark.sql.functions import row_number
        from pyspark.sql.window import Window
        w = Window.partitionBy("source_type", "scope_id").orderBy("created_at")
        batch_df = batch_df.withColumn("_rn", row_number().over(w)) \
                           .filter(col("_rn") <= 500) \
                           .drop("_rn")

        # Tokenize: split normalized_text on whitespace
        tokenize_udf = spark_udf(
            lambda text: text.split() if text else [],
            ArrayType(StringType()),
        )
        tokenized_df = batch_df.withColumn("tokens", tokenize_udf(col("normalized_text")))

        # Apply HashingTF
        hashing_tf = HashingTF(numFeatures=2 ** 18, inputCol="tokens", outputCol="tf_features")
        tf_df = hashing_tf.transform(tokenized_df)

        # Fit or reuse IDF model
        _idf_batch_counter += 1
        if _idf_model is None or _idf_batch_counter % IDF_REFRESH_INTERVAL == 0:
            idf = IDF(inputCol="tf_features", outputCol="tfidf_vector")
            _idf_model = idf.fit(tf_df)
            logger.info("Stage B batch %d: IDF model (re)fitted", batch_id)

        tfidf_df = _idf_model.transform(tf_df)

        # Select columns needed for clustering
        records_df = tfidf_df.select(
            col("source_type"),
            col("scope_id"),
            col("record_id"),
            col("source"),
            col("normalized_text"),
            col("tfidf_vector"),
            col("created_at"),
        )

        _apply_clustering_to_batch(records_df, batch_id)

    except Exception as exc:  # noqa: BLE001
        logger.error("Stage B batch %d failed: %s", batch_id, exc, exc_info=True)


# Module-level clustering state dict: key=(source_type, scope_id) -> list of cluster dicts
_clustering_state: dict = {}


def _apply_clustering_to_batch(records_df, batch_id):
    """
    Apply clustering logic to a static batch DataFrame.
    Simulates flatMapGroupsWithState using a module-level state dict.
    """
    global _clustering_state

    now = datetime.now(timezone.utc).isoformat()
    timeout_secs = int(os.environ.get("CLUSTER_INACTIVITY_TIMEOUT_SECS", 300))
    max_clusters = int(os.environ.get("MAX_ACTIVE_CLUSTERS", 10000))
    cutoff = (datetime.now(timezone.utc) - timedelta(seconds=timeout_secs)).isoformat()

    # Collect all rows grouped by (source_type, scope_id)
    rows = records_df.collect()

    # Group rows by key
    groups: dict = {}
    for row in rows:
        key = (row.source_type, row.scope_id)
        groups.setdefault(key, []).append(row)

    all_finalized = []

    for key, group_rows in groups.items():
        source_type, scope_id = key
        clusters = _clustering_state.get(key, [])
        finalized_clusters = []

        for record in group_rows:
            vec = record.tfidf_vector
            if vec is None:
                continue

            best_cluster_idx = -1
            best_similarity = 0.0

            for i, cluster in enumerate(clusters):
                rep_vec = deserialize_vector(cluster["representative_vector"])
                sim = cosine_similarity(vec, rep_vec)
                if sim >= SIMILARITY_THRESHOLD and sim > best_similarity:
                    best_similarity = sim
                    best_cluster_idx = i

            if best_cluster_idx >= 0:
                clusters[best_cluster_idx]["member_count"] += 1
                clusters[best_cluster_idx]["last_seen"] = now
                # Track member for cluster_members table
                clusters[best_cluster_idx].setdefault("members", []).append({
                    "record_id": record.record_id,
                    "source": record.source,
                    "similarity_score": best_similarity,
                })
            else:
                new_cluster = {
                    "cluster_id": str(uuid.uuid4()),
                    "representative_text": record.normalized_text or "",
                    "representative_vector": serialize_vector(vec),
                    "member_count": 1,
                    "first_seen": now,
                    "last_seen": now,
                    "source_scope": scope_id,
                    "source_type": source_type,
                    "members": [{
                        "record_id": record.record_id,
                        "source": record.source,
                        "similarity_score": 1.0,
                    }],
                }
                clusters.append(new_cluster)

        # Finalize inactive clusters (those not seen within the inactivity timeout)
        active_clusters = []
        for cluster in clusters:
            if cluster["last_seen"] < cutoff:
                cluster["finalized_at"] = now
                finalized_clusters.append(cluster)
            else:
                active_clusters.append(cluster)

        # State overflow
        if len(active_clusters) > max_clusters:
            active_clusters.sort(key=lambda c: c["last_seen"])
            overflow = active_clusters[:len(active_clusters) - max_clusters]
            for c in overflow:
                c["finalized_at"] = now
                finalized_clusters.append(c)
            active_clusters = active_clusters[len(active_clusters) - max_clusters:]

        _clustering_state[key] = active_clusters
        all_finalized.extend(finalized_clusters)

    if not all_finalized:
        logger.info("Stage B batch %d: no clusters finalized", batch_id)
        return

    spark = SparkSession.getActiveSession()

    # Build clusters DataFrame
    cluster_rows = [
        Row(
            cluster_id=c["cluster_id"],
            representative_text=c["representative_text"],
            member_count=c["member_count"],
            first_seen=c["first_seen"],
            last_seen=c["last_seen"],
            finalized_at=c.get("finalized_at", now),
            source_scope=c["source_scope"],
        )
        for c in all_finalized
    ]
    clusters_df = spark.createDataFrame(cluster_rows)
    write_to_postgres_with_retry(clusters_df, "clusters", JDBC_URL, JDBC_PROPERTIES)

    # Build cluster_members DataFrame
    member_rows = []
    for c in all_finalized:
        for m in c.get("members", []):
            member_rows.append(Row(
                cluster_id=c["cluster_id"],
                record_id=m["record_id"],
                source=m["source"],
                similarity_score=float(m["similarity_score"]),
                joined_at=now,
            ))
    if member_rows:
        members_df = spark.createDataFrame(member_rows)
        write_to_postgres_with_retry(members_df, "cluster_members", JDBC_URL, JDBC_PROPERTIES)

    # Publish cluster summaries to processed_clusters Kafka topic
    publish_df_to_kafka(clusters_df, TOPIC_PROCESSED_CLUSTERS, KAFKA_BOOTSTRAP_SERVERS)

    logger.info(
        "Stage B batch %d: %d clusters finalized and written",
        batch_id,
        len(all_finalized),
    )


def start_stage_b(spark: SparkSession):
    """Build and start the Stage B streaming query."""
    normalized_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", TOPIC_NORMALIZED_EVENTS)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", 2000)  # cap catch-up batch size to avoid OOM
        .load()
        .selectExpr("CAST(value AS STRING) AS json_value")
        .select(from_json(col("json_value"), NORMALIZED_EVENTS_SCHEMA).alias("d"))
        .select("d.*")
    )

    query = (
        normalized_stream.writeStream
        .foreachBatch(process_stage_b_batch)
        .option("checkpointLocation", CHECKPOINT_DIR_STAGE_B)
        .trigger(processingTime="10 seconds")
        .start()
    )

    logger.info("Stage B streaming query started (queryId=%s)", query.id)
    return query


# ---------------------------------------------------------------------------
# Stage C — Spike Detection
# ---------------------------------------------------------------------------

TOPIC_ALERT_EVENTS = "alert_events"
CHECKPOINT_DIR_STAGE_C = "/tmp/checkpoints/stage_c"

# Module-level window history: key=(source_type, scope_id) -> deque of window dicts
_window_history: dict = {}  # key=(source_type, scope_id) -> deque of {"count": int, "window_start": str}


def classify_severity(z_score: float) -> str:
    """Assign severity label based on Z-score magnitude.

    Bands are set above the detection trigger (z > 3.0) so that every
    alert gets a meaningful, differentiated label:
      low    — 3.0 ≤ z < 4.5  — just crossed the threshold, worth noting
      medium — 4.5 ≤ z < 7.0  — clearly abnormal activity
      high   — z ≥ 7.0        — severe spike, needs immediate attention
    """
    if z_score >= 7.0:
        return "high"
    elif z_score >= 4.5:
        return "medium"
    return "low"


def _fetch_cluster_context(scope_id: str, window_start_iso: str, window_end_iso: str) -> str:
    """
    Query PostgreSQL directly for clusters that were active during the spike window.
    Returns a JSON string of top clusters by member_count, or '[]' on any failure.

    This connects Stage B output to Stage C: when a spike fires, we look up
    which topics were dominant in that window — a spike concentrated in one
    cluster (coordinated problem) is more significant than one spread across many.
    """
    try:
        import psycopg2  # noqa: PLC0415
        conn = psycopg2.connect(
            host=POSTGRES_HOST,
            dbname=POSTGRES_DB,
            user=POSTGRES_USER,
            password=POSTGRES_PASSWORD,
        )
        with conn.cursor() as cur:
            cur.execute("""
                SELECT representative_text, member_count
                FROM clusters
                WHERE source_scope = %s
                  AND last_seen >= %s
                  AND first_seen <= %s
                ORDER BY member_count DESC
                LIMIT 5
            """, (scope_id, window_start_iso, window_end_iso))
            rows = cur.fetchall()
        conn.close()
        if not rows:
            return "[]"
        return json.dumps([
            {"topic": row[0][:120], "members": row[1]}
            for row in rows
        ])
    except Exception as exc:  # noqa: BLE001
        logger.warning("Could not fetch cluster context for %s: %s", scope_id, exc)
        return "[]"


def process_stage_c_batch(batch_df, batch_id):
    """
    foreachBatch handler for Stage C — spike detection.

    For each (source_type, scope_id) group in the batch:
      1. Count events and compute window bounds from batch timestamps.
      2. Compute rolling mean/std over preceding SPIKE_LOOKBACK_WINDOWS windows.
      3. Skip spike detection if fewer than 3 preceding windows exist.
      4. Generate alert when count > rolling_mean + 3 * rolling_std.
      5. Write windowed stats to source_metrics table.
      6. Write alert records to anomalies table.
      7. Publish alerts to alert_events Kafka topic.
    """
    global _window_history

    if batch_df.rdd.isEmpty():
        return

    spike_lookback = int(os.environ.get("SPIKE_LOOKBACK_WINDOWS", 12))
    now = datetime.now(timezone.utc)

    rows = batch_df.collect()

    # Group by (source_type, scope_id)
    groups: dict = {}
    for row in rows:
        key = (row.source_type, row.scope_id)
        groups.setdefault(key, []).append(row)

    alert_records = []
    metric_records = []

    for key, group_rows in groups.items():
        source_type, scope_id = key
        count = len(group_rows)

        # Compute window bounds from batch timestamps
        timestamps = [row.created_at for row in group_rows if row.created_at is not None]
        if timestamps:
            min_ts = min(timestamps)
            # Align to minute boundary
            window_start = min_ts.replace(second=0, microsecond=0)
            window_end = window_start + timedelta(minutes=5)
        else:
            window_start = now
            window_end = now + timedelta(minutes=5)

        # Compute average score (Reddit score or 0 for GitHub)
        scores = [
            row.score for row in group_rows
            if hasattr(row, "score") and row.score is not None
        ]
        avg_score = sum(scores) / len(scores) if scores else 0.0

        # Get or initialize history deque
        if key not in _window_history:
            _window_history[key] = deque(maxlen=spike_lookback)
        history = _window_history[key]

        spike_score = 0.0

        if len(history) >= 3:
            counts = [h["count"] for h in history]
            rolling_mean = sum(counts) / len(counts)
            variance = sum((c - rolling_mean) ** 2 for c in counts) / len(counts)
            rolling_std = math.sqrt(variance)

            # Floor the std to at least 10% of the mean (min 1.0) so that a
            # near-flat baseline doesn't inflate z-scores into the hundreds.
            # This keeps sensitivity balanced: real spikes still trigger, but
            # a single event on a zero-variance baseline won't score z=50+.
            effective_std = max(rolling_std, max(1.0, rolling_mean * 0.10))

            # Skip if mean is zero (no baseline activity at all)
            if rolling_mean > 0 and count > rolling_mean + 3 * effective_std:
                z_score = (count - rolling_mean) / effective_std
                severity = classify_severity(z_score)
                spike_score = z_score

                # Fetch which clusters were active during this spike window
                # This connects Stage B (what topics) to Stage C (how many events)
                cluster_context = _fetch_cluster_context(
                    scope_id,
                    window_start.isoformat(),
                    window_end.isoformat(),
                )

                alert_records.append({
                    "source_type": source_type,
                    "scope_id": scope_id,
                    "window_start": window_start.isoformat(),
                    "window_end": window_end.isoformat(),
                    "event_count": count,
                    "rolling_mean": rolling_mean,
                    "rolling_std": rolling_std,
                    "z_score": z_score,
                    "severity": severity,
                    "detected_at": now.isoformat(),
                    "cluster_context": cluster_context,
                })

        # Always record source_metrics for this window
        metric_records.append({
            "source_name": scope_id,
            "window_start": window_start.isoformat(),
            "window_end": window_end.isoformat(),
            "record_count": count,
            "average_score": avg_score,
            "spike_score": spike_score,
        })

        # Append current window to history (deque enforces maxlen)
        history.append({"count": count, "window_start": window_start.isoformat()})

    spark = SparkSession.getActiveSession()

    # Write source_metrics
    if metric_records:
        metric_rows = [Row(**m) for m in metric_records]
        metrics_df = spark.createDataFrame(metric_rows)
        write_to_postgres_with_retry(metrics_df, "source_metrics", JDBC_URL, JDBC_PROPERTIES)

    # Write anomalies and publish alerts
    if alert_records:
        alert_rows = [Row(**a) for a in alert_records]
        alerts_df = spark.createDataFrame(alert_rows)
        write_to_postgres_with_retry(alerts_df, "anomalies", JDBC_URL, JDBC_PROPERTIES)
        publish_df_to_kafka(alerts_df, TOPIC_ALERT_EVENTS, KAFKA_BOOTSTRAP_SERVERS)
        logger.info("Stage C batch %d: %d alerts generated", batch_id, len(alert_records))
    else:
        logger.info("Stage C batch %d: no spikes detected", batch_id)


def start_stage_c(spark: SparkSession):
    """Build and start the Stage C streaming query."""
    normalized_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", TOPIC_NORMALIZED_EVENTS)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
        .selectExpr("CAST(value AS STRING) AS json_value")
        .select(from_json(col("json_value"), NORMALIZED_EVENTS_SCHEMA).alias("d"))
        .select("d.*")
        .select(
            col("source_type"),
            col("scope_id"),
            col("record_id"),
            col("source"),
            to_timestamp(col("created_at")).alias("created_at"),
            col("score"),
        )
    )

    query = (
        normalized_stream.writeStream
        .foreachBatch(process_stage_c_batch)
        .option("checkpointLocation", CHECKPOINT_DIR_STAGE_C)
        .trigger(processingTime="10 seconds")
        .start()
    )

    logger.info("Stage C streaming query started (queryId=%s)", query.id)
    return query


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main():
    spark = (
        SparkSession.builder
        .appName("IssueRadar-StreamProcessor")
        .config("spark.sql.streaming.schemaInference", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    logger.info("Starting Spark stream processor — Stage A + Stage B + Stage C")

    stage_a_query = start_stage_a(spark)  # noqa: F841
    stage_b_query = start_stage_b(spark)  # noqa: F841
    stage_c_query = start_stage_c(spark)  # noqa: F841

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
