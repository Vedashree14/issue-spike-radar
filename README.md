# Developer Ecosystem Issue Spike Radar

A real-time streaming pipeline that monitors major open-source GitHub repositories for unusual spikes in developer activity. The system ingests raw events from the GitHub API, processes them through Apache Spark Structured Streaming across three stages (normalization, TF-IDF clustering, and z-score spike detection), persists results in PostgreSQL, and surfaces alerts through a Grafana dashboard with AI-generated incident summaries and LLM-labeled topic clusters.

---

## Overview

Large open-source projects receive thousands of issues, comments, and events daily. Sudden spikes in this activity often signal a critical bug, a breaking release, or a surge in community interest. This pipeline detects those spikes automatically, classifies their severity, identifies the dominant topic driving the spike using text clustering, and generates a plain-language explanation of what caused it.

The pipeline runs entirely in Docker and processes data in near real-time with a 10-second micro-batch interval.

---

## System Architecture

```
GitHub API  (11 repositories)
      |
      v
GitHub Collector  ──────────────────────────────────────────────────
      |                                                              |
      v                                                              |
Apache Kafka                                                         |
  github_issues_raw                                                  |
  github_comments_raw                                                |
  github_events_raw                                                  |
      |                                                              |
      v                                                              |
Spark Structured Streaming                                           |
  Stage A  Ingestion and Normalization                               |
           spaCy NER, NLTK stopwords, deduplication                 |
           --> raw_events, normalized_events                         |
           --> normalized_events (Kafka)                             |
                                                                     |
  Stage B  TF-IDF Clustering                                         |
           HashingTF + IDF, cosine similarity (threshold 0.75)       |
           per-repo sampling (500 records/scope), batch finalization |
           --> clusters (with cluster_label), cluster_members        |
           --> processed_clusters (Kafka)                            |
                                                                     |
  Stage C  Spike Detection                                           |
           rolling mean + std, effective_std floor                   |
           z-score threshold: mean + 3 * effective_std               |
           cluster context join at alert time                        |
           severity: low / medium / high                             |
           --> anomalies (with cluster_context), source_metrics      |
           --> alert_events (Kafka)                                  |
      |                                                              |
      v                                                              |
PostgreSQL  <────────────────────────────────────────────────────────
  raw_events, normalized_events, clusters, cluster_members,
  anomalies, source_metrics, llm_summaries
      |
      v
LLM Summarizer  (Groq LLaMA 3)
  Thread 1: reads anomalies --> window-scoped content fetch
            --> 2-sentence incident summary --> llm_summaries
  Thread 2: reads unlabeled clusters --> member title sample
            --> 6-10 word cluster label --> clusters.cluster_label
      |
      v
Grafana Dashboard  (30-second auto-refresh)
  http://localhost:3000
```

---

## Monitored Repositories

| Repository | Domain |
|---|---|
| microsoft/vscode | Editor / IDE |
| kubernetes/kubernetes | Container orchestration |
| tensorflow/tensorflow | Machine learning |
| pandas-dev/pandas | Data analysis |
| nodejs/node | JavaScript runtime |
| facebook/react | UI framework |
| vercel/next.js | Web framework |
| django/django | Web framework |
| numpy/numpy | Scientific computing |
| pytorch/pytorch | Machine learning |
| grafana/grafana | Observability |
| apache/spark | Distributed computing |

---

## Spike Detection Logic

Stage C maintains a rolling window history per `(source_type, scope_id)` pair. For each new 5-minute window:

1. Requires at least 3 preceding windows before evaluating (cold start protection).
2. Computes rolling mean and standard deviation over the lookback window (default 12 windows).
3. Applies an effective standard deviation floor: `max(real_std, max(1.0, mean * 0.10))` to prevent inflated z-scores on flat baselines where real_std approaches zero.
4. Triggers an alert when `event_count > mean + 3 * effective_std`.
5. Computes z-score: `(event_count - mean) / effective_std`.
6. Classifies severity. Bands start at the detection threshold (z=3.0) so every alert receives a meaningful label:
   - Low: z in [3.0, 4.5) — just crossed the threshold
   - Medium: z in [4.5, 7.0) — clearly abnormal
   - High: z >= 7.0 — severe, needs immediate attention
7. Queries the clusters table to find which topic cluster dominated the spike window and stores it as `cluster_context` in the anomaly record.

---

## TF-IDF Clustering

Stage B groups similar issues and comments together using TF-IDF vectorization and cosine similarity:

1. Each normalized text record is tokenized and transformed by HashingTF (2^18 features).
2. An IDF model is fitted on the batch and applied to produce TF-IDF vectors.
3. Records are grouped by `(source_type, scope_id)`. Each record's vector is compared against existing cluster representatives using cosine similarity.
4. Records with similarity >= 0.75 join the nearest cluster. Others start a new cluster.
5. Clusters inactive for `CLUSTER_INACTIVITY_TIMEOUT_SECS` are finalized and written to PostgreSQL.
6. To prevent OOM on large catch-up batches, Stage B samples up to 500 records per scope per batch using a window function.
7. Batch 0 (historical catch-up) force-finalizes all clusters immediately.

The LLM Summarizer runs a background thread that generates short human-readable labels (6-10 words) for clusters with 5+ members by sending a sample of member titles to Groq LLaMA 3.

---

## Stage B to Stage C Connection

When a spike alert is generated, Stage C queries the clusters table to find which cluster the spiking records belong to. This connects the two stages:

- Stage C answers: *something unusual happened at this time for this repo*
- Stage B answers: *those records were about this specific topic*

The Grafana dashboard shows this as the `dominant_topic` column in the Spike Alert Feed, derived by joining `anomalies` → `normalized_events` → `cluster_members` → `clusters` at query time.

---

## LLM Summarization

The LLM Summarizer runs two concurrent tasks:

**Incident summaries:** For each new spike alert, fetches issue titles and comment snippets from the spike window specifically (not the whole repo history), then calls Groq LLaMA 3 to produce a 2-sentence plain-English explanation. The first sentence names the specific feature or bug. The second sentence explains why activity spiked.

**Cluster labels:** For each cluster with 5+ members and no label yet, fetches a sample of member titles and calls Groq to produce a 6-10 word descriptive label such as `"Copilot Chat model and feature issues"` or `"React Compiler memoization and closure bugs"`. Labels are stored in `clusters.cluster_label` and used in both the Topic Clusters panel and the Spike Alert Feed.

---

## Requirements

- Docker and Docker Compose
- GitHub Personal Access Token with `repo` read scope
- Groq API key (https://console.groq.com)

---

## Getting Started

```bash
# 1. Clone the repository
git clone https://github.com/your-username/issue-spike-radar.git
cd issue-spike-radar

# 2. Configure environment
cp .env.example .env
# Open .env and set GITHUB_TOKEN and GROQ_API_KEY

# 3. Start the full stack
docker-compose up -d
```

Dependency ordering is enforced via `depends_on` health checks. PostgreSQL and Kafka initialise first, followed by the collector and Spark processor, then Grafana and pgAdmin.

To rebuild only the Spark processor after a code change without losing data:

```bash
docker-compose up -d --build spark_processor
```

---

## Services

| Service | Port | Description |
|---|---|---|
| `kafka` | 9092 | Apache Kafka 4.1.2 in KRaft mode |
| `postgres` | 5432 | PostgreSQL 16, persistent via named volume |
| `github_collector` | — | GitHub REST API collector, 1-hour cycle |
| `spark_processor` | — | Spark Structured Streaming, Stages A/B/C |
| `llm_summarizer` | — | Groq LLaMA 3 summarization + cluster labeling |
| `grafana` | 3000 | Dashboard — http://localhost:3000 |
| `pgadmin` | 5050 | Database browser — http://localhost:5050 |

---

## Kafka Topics

| Topic | Retention | Description |
|---|---|---|
| `github_issues_raw` | 24h | Raw GitHub issue payloads |
| `github_comments_raw` | 24h | Raw GitHub comment payloads |
| `github_events_raw` | 24h | Raw GitHub event payloads |
| `normalized_events` | 7d | Normalized text from Stage A |
| `processed_clusters` | 7d | Finalized cluster summaries from Stage B |
| `alert_events` | 7d | Spike alert records from Stage C |

---

## Configuration

| Variable | Default | Description |
|---|---|---|
| `GITHUB_TOKEN` | — | GitHub Personal Access Token (required) |
| `GROQ_API_KEY` | — | Groq API key for LLM summarization and cluster labeling (required) |
| `SPIKE_LOOKBACK_WINDOWS` | 12 | Preceding windows used for rolling statistics |
| `CLUSTER_INACTIVITY_TIMEOUT_SECS` | 10 | Seconds before an inactive cluster is written to DB |
| `MAX_ACTIVE_CLUSTERS` | 10000 | Maximum clusters held in Spark memory |
| `ENABLE_REDDIT` | false | Enable Reddit data collection |

---

## Database

Browse data visually via pgAdmin at http://localhost:5050 using credentials `admin@admin.com` / `admin`. Add a server with host `postgres`, port `5432`, database `issue_radar`, user `radar`, password `radar123`.

Or connect directly from the terminal:

```bash
docker exec -it capstone-postgres-1 psql -U radar -d issue_radar
```

Key tables:

| Table | Description |
|---|---|
| `raw_events` | Every ingested event before normalization |
| `normalized_events` | Cleaned text with extracted entities |
| `clusters` | Finalized TF-IDF text clusters with LLM-generated labels |
| `cluster_members` | Individual records assigned to each cluster |
| `anomalies` | Detected spike alerts with z-score, severity, and cluster context |
| `source_metrics` | 5-minute windowed event counts per scope |
| `llm_summaries` | AI-generated incident summaries for each alert |

---

## Grafana Dashboard

Open http://localhost:3000. Default credentials: `admin` / `admin`. Change the password after first login if deploying beyond a local environment.

The dashboard refreshes every 30 seconds and is scoped to the last 7 days by default. All panels respond to the time picker in the top right.

Panels:

| Panel | What it shows |
|---|---|
| Raw Events / Normalized Events | Pipeline health — ingestion and normalization counts |
| Spike Alerts | Number of detected anomalies in the time window |
| Active Repos | Repositories actively sending data |
| Events Over Time | Hourly activity volume by source type |
| Events by Repository | Which repos are most active |
| Issue vs Comment vs Event | Activity type breakdown |
| Spike Alert Feed | All detected spikes sorted by z-score, with severity colour coding, dominant topic (from clustering), and GitHub links |
| AI Summaries | Groq LLaMA 3 incident summaries scoped to the spike window |
| 5-Minute Spike Windows | Individual detection windows sorted by spike score |
| Topic Clusters | LLM-labeled recurring topic groups with member counts |

Severity colour coding applied consistently across all panels:

| Severity | Z-score range | Colour |
|---|---|---|
| Low | 3.0 to 4.5 | Yellow |
| Medium | 4.5 to 7.0 | Orange |
| High | 7.0 and above | Red |

---

## Running Tests

```bash
python3 -m pytest tests/ -v
```

87 tests across three test files covering:

- Severity classification bands and spike detection threshold
- Rolling mean, standard deviation, and effective\_std floor
- Minimum history enforcement and zero-std guard
- Cosine similarity correctness (identical, orthogonal, partial, zero vectors)
- Vector serialization and deserialization roundtrip
- Text normalization (stopwords, code blocks, URLs, Markdown)
- Cluster assignment, inactivity finalization, and overflow eviction
- retry\_with\_backoff and RateLimiter behaviour
- Shared data model serialization
- GitHub collector pull request filtering and pagination cap
- Reddit comment tree flattening and recursion
- LLM prompt construction and clean\_text output
- Infrastructure smoke tests (Docker Compose, Kafka topics, schema, Grafana)

---

## Project Structure

```
.
├── collectors/
│   ├── github/              # GitHub API collector service
│   └── reddit/              # Reddit API collector service (optional)
├── db/
│   ├── init.sql             # Database and user initialization
│   └── schema.sql           # Full table and index definitions
├── grafana/
│   └── provisioning/
│       ├── dashboards/      # Dashboard JSON and provider config
│       └── datasources/     # PostgreSQL datasource config
├── llm_summarizer/
│   ├── llm_summarizer.py    # Incident summary generation
│   └── cluster_labeler.py   # Background cluster label generation
├── spark/
│   └── stream_processor.py  # All three Spark streaming stages
├── tests/
│   ├── integration/         # Smoke tests for project structure
│   └── unit/                # Unit tests for all pipeline logic
├── reports/
│   ├── generate_report_figures.py   # Figures 1-8 and Tables 1-4
│   └── generate_extra_figures.py    # Figures 9-14 and Tables 5-8
├── .env.example             # Environment variable template
├── docker-compose.yml       # Full stack definition
└── README.md
```

---

## License

MIT
