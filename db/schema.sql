-- db/schema.sql
-- Full schema for the issue_radar database.
-- All tables use CREATE TABLE IF NOT EXISTS for idempotent initialization.

CREATE TABLE IF NOT EXISTS raw_events (
    id          BIGSERIAL PRIMARY KEY,
    source      VARCHAR(20)  NOT NULL,
    source_type VARCHAR(30)  NOT NULL,
    record_id   VARCHAR(100) NOT NULL,
    scope_id    VARCHAR(200) NOT NULL,
    raw_json    TEXT         NOT NULL,
    ingested_at TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    created_at  TIMESTAMPTZ  NOT NULL
);

CREATE TABLE IF NOT EXISTS normalized_events (
    id               BIGSERIAL PRIMARY KEY,
    raw_event_id     BIGINT REFERENCES raw_events(id) ON DELETE CASCADE,
    source           VARCHAR(20)  NOT NULL,
    source_type      VARCHAR(30)  NOT NULL,
    record_id        VARCHAR(100) NOT NULL,
    scope_id         VARCHAR(200) NOT NULL,
    title            TEXT,
    normalized_text  TEXT         NOT NULL,
    tokens           TEXT         NOT NULL DEFAULT '',
    entities         TEXT         NOT NULL DEFAULT '[]',
    normalized_title TEXT,
    created_at       TIMESTAMPTZ  NOT NULL,
    processed_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS clusters (
    id                 BIGSERIAL PRIMARY KEY,
    cluster_id         TEXT         NOT NULL UNIQUE DEFAULT gen_random_uuid()::text,
    representative_text TEXT        NOT NULL,
    member_count       INT          NOT NULL DEFAULT 0,
    first_seen         TEXT         NOT NULL,
    last_seen          TEXT         NOT NULL,
    finalized_at       TEXT,
    source_scope       VARCHAR(200) NOT NULL
);

CREATE TABLE IF NOT EXISTS cluster_members (
    id               BIGSERIAL PRIMARY KEY,
    cluster_id       TEXT         NOT NULL REFERENCES clusters(cluster_id) ON DELETE CASCADE,
    record_id        VARCHAR(100) NOT NULL,
    source           VARCHAR(20)  NOT NULL,
    similarity_score FLOAT        NOT NULL,
    joined_at        TEXT         NOT NULL,
    UNIQUE (cluster_id, record_id)
);

CREATE TABLE IF NOT EXISTS anomalies (
    id           BIGSERIAL PRIMARY KEY,
    source_type  VARCHAR(30)  NOT NULL,
    scope_id     VARCHAR(200) NOT NULL,
    window_start TEXT         NOT NULL,
    window_end   TEXT         NOT NULL,
    event_count  INT          NOT NULL,
    rolling_mean FLOAT        NOT NULL,
    rolling_std  FLOAT        NOT NULL,
    z_score      FLOAT        NOT NULL,
    severity     VARCHAR(10)  NOT NULL CHECK (severity IN ('low', 'medium', 'high')),
    detected_at  TEXT         NOT NULL
);

CREATE TABLE IF NOT EXISTS source_metrics (
    id            BIGSERIAL PRIMARY KEY,
    source_name   VARCHAR(200) NOT NULL,
    window_start  TEXT         NOT NULL,
    window_end    TEXT         NOT NULL,
    record_count  INT          NOT NULL,
    average_score FLOAT        NOT NULL DEFAULT 0,
    spike_score   FLOAT        NOT NULL DEFAULT 0
);

-- Indexes
CREATE INDEX IF NOT EXISTS idx_raw_events_source_record  ON raw_events(source, record_id, created_at);
CREATE INDEX IF NOT EXISTS idx_raw_events_scope          ON raw_events(scope_id);
CREATE INDEX IF NOT EXISTS idx_normalized_scope          ON normalized_events(scope_id);
CREATE INDEX IF NOT EXISTS idx_normalized_created        ON normalized_events(created_at);
CREATE INDEX IF NOT EXISTS idx_anomalies_scope           ON anomalies(scope_id, window_start);
CREATE INDEX IF NOT EXISTS idx_source_metrics_name       ON source_metrics(source_name, window_start);
CREATE INDEX IF NOT EXISTS idx_cluster_members_cluster   ON cluster_members(cluster_id);

CREATE TABLE IF NOT EXISTS llm_summaries (
    id              BIGSERIAL PRIMARY KEY,
    anomaly_id      BIGINT REFERENCES anomalies(id) ON DELETE CASCADE,
    scope_id        VARCHAR(200) NOT NULL,
    source_type     VARCHAR(30)  NOT NULL,
    window_start    TEXT         NOT NULL,
    severity        VARCHAR(10)  NOT NULL,
    event_count     INT          NOT NULL,
    z_score         FLOAT        NOT NULL,
    summary         TEXT         NOT NULL,
    sample_titles   TEXT,
    generated_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_llm_summaries_scope ON llm_summaries(scope_id, generated_at);
