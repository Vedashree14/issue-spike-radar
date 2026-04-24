# Developer Ecosystem Issue Spike Radar

A real-time streaming pipeline that monitors major open-source GitHub repositories for unusual spikes in developer activity. The system ingests raw events from the GitHub API, processes them through Apache Spark Structured Streaming, detects statistical anomalies using z-score analysis, and surfaces alerts through a Grafana dashboard with AI-generated incident summaries.

---

## Overview

Large open-source projects receive thousands of issues, comments, and events daily. Sudden spikes in this activity often signal a critical bug, a breaking release, or a surge in community interest. This pipeline detects those spikes automatically, classifies their severity, and generates a plain-language explanation of what caused them.

The pipeline runs entirely in Docker and processes data in near real-time with a 10-second micro-batch interval.

---

## System Architecture

```
GitHub API  (12 repositories)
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
           HashingTF + IDF, cosine similarity assignment             |
           inactivity-based finalization                             |
           --> clusters, cluster_members                             |
           --> processed_clusters (Kafka)                            |
                                                                     |
  Stage C  Spike Detection                                           |
           rolling mean + std, effective_std floor                   |
           z-score threshold: mean + 3 * effective_std               |
           severity: low / medium / high                             |
           --> anomalies, source_metrics                             |
           --> alert_events (Kafka)                                  |
      |                                                              |
      v                                                              |
PostgreSQL  <────────────────────────────────────────────────────────
  raw_events, normalized_events, clusters, cluster_members,
  anomalies, source_metrics, llm_summaries
      |
      v
LLM Summarizer  (Groq LLaMA 3)
  reads anomalies --> generates plain-text summary --> llm_summaries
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

Stage C maintains a rolling window history per (source\_type, scope\_id) pair. For each new 5-minute window:

1. Requires at least 3 preceding windows before evaluating.
2. Computes rolling mean and standard deviation over the lookback window (default 12).
3. Applies an effective standard deviation floor: `max(real_std, max(1.0, mean * 0.10))` to prevent inflated z-scores on flat baselines.
4. Triggers an alert when `event_count > mean + 3 * effective_std`.
5. Computes z-score: `(event_count - mean) / effective_std`.
6. Classifies severity:
   - Low: z in [3.0, 4.5)
   - Medium: z in [4.5, 7.0)
   - High: z >= 7.0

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

Dependency ordering is enforced via `depends_on` health checks. PostgreSQL and Kafka initialise first, followed by the collector and Spark processor, then Grafana.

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
| `github_collector` | — | GitHub REST API collector |
| `spark_processor` | — | Spark Structured Streaming, all three stages |
| `llm_summarizer` | — | Groq LLaMA 3 summarization service |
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
| `GROQ_API_KEY` | — | Groq API key for LLM summarization (required) |
| `SPIKE_LOOKBACK_WINDOWS` | 12 | Preceding windows used for rolling statistics |
| `CLUSTER_INACTIVITY_TIMEOUT_SECS` | 300 | Seconds before an inactive cluster is written to DB |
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
| `clusters` | Finalized TF-IDF text clusters |
| `cluster_members` | Individual records assigned to each cluster |
| `anomalies` | Detected spike alerts with z-score and severity |
| `source_metrics` | 5-minute windowed event counts per scope |
| `llm_summaries` | AI-generated summaries for each alert |

---

## Grafana Dashboard

Open http://localhost:3000. Default credentials: `admin` / `admin`. Change the password after first login if deploying beyond a local environment.

The dashboard refreshes every 30 seconds and is scoped to the last 7 days by default. Use the time picker in the top right to zoom into any window.

Panels:

- Raw event volume and normalized event counts (stat panels)
- Events over time by source type (time series)
- Events by repository (bar chart)
- Issue vs Comment vs Event breakdown (pie chart)
- Spike Alert Feed — sortable by z-score, with severity colour coding
- AI Summaries from Groq LLaMA 3
- 5-minute spike windows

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
├── llm_summarizer/          # Groq LLaMA 3 summarization service
├── spark/
│   └── stream_processor.py  # All three Spark streaming stages
├── tests/
│   ├── integration/         # Smoke tests for project structure
│   └── unit/                # Unit tests for all pipeline logic
├── .env.example             # Environment variable template
├── docker-compose.yml       # Full stack definition
└── README.md
```

---

## License

MIT
