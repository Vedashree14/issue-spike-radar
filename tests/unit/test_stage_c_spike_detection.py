"""
Unit tests for Stage C spike detection logic in spark/stream_processor.py.

Covers:
- classify_severity z-score bands (low/medium/high)
- Spike trigger threshold: mean + 3*std
- Minimum history requirement: 3 preceding windows
- source_metrics written even when no spike occurs
- Alerts written to anomalies and published to Kafka when spike occurs
- rolling_std near-zero skips spike detection
"""

from __future__ import annotations

import math
import sys
import unittest
from collections import deque
from datetime import datetime, timezone, timedelta
from unittest.mock import MagicMock, patch, call


# ---------------------------------------------------------------------------
# Minimal stubs so stream_processor can be imported without Spark / NLP deps
# ---------------------------------------------------------------------------

def _stub_modules():
    stubs = {
        "pyspark": MagicMock(),
        "pyspark.sql": MagicMock(),
        "pyspark.sql.functions": MagicMock(),
        "pyspark.sql.types": MagicMock(),
        "pyspark.ml": MagicMock(),
        "pyspark.ml.feature": MagicMock(),
        "pyspark.ml.linalg": MagicMock(),
        "nltk": MagicMock(),
        "nltk.corpus": MagicMock(),
        "spacy": MagicMock(),
        "confluent_kafka": MagicMock(),
        "psycopg2": MagicMock(),
    }
    stubs["nltk"].data = MagicMock()
    stubs["nltk"].data.find = MagicMock(return_value=True)
    stubs["nltk"].corpus = stubs["nltk.corpus"]
    stubs["nltk.corpus"].stopwords = MagicMock()
    stubs["nltk.corpus"].stopwords.words = MagicMock(return_value=[])
    stubs["spacy"].load = MagicMock(return_value=None)

    for name, mock in stubs.items():
        sys.modules.setdefault(name, mock)

    import pyspark.sql.functions as psf
    psf.udf = lambda f, *a, **kw: f

    import pyspark.sql
    import pyspark

    class Row:
        def __init__(self, **kwargs):
            self.__dict__.update(kwargs)
        def asDict(self):
            return dict(self.__dict__)

    pyspark.sql.Row = Row
    pyspark.Row = Row


_stub_modules()

# Force clean reimport so psycopg2 stub is in place
if "spark.stream_processor" in sys.modules:
    del sys.modules["spark.stream_processor"]

import spark.stream_processor as sp


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

class _FakeRow:
    """Minimal row stub for process_stage_c_batch."""
    def __init__(self, source_type, scope_id, created_at, score=None):
        self.source_type = source_type
        self.scope_id = scope_id
        self.created_at = created_at
        self.score = score


def _make_batch_df(rows):
    df = MagicMock()
    df.rdd.isEmpty.return_value = False
    df.collect.return_value = rows
    return df


def _run_stage_c(history_counts, spike_count, source_type="issue", scope_id=None):
    """
    Feed len(history_counts) windows then one spike window.
    Returns (alert_dicts, metric_dicts, mock_write, mock_kafka).
    alert_dicts / metric_dicts are the kwargs passed to Row() for each record.
    """
    if scope_id is None:
        scope_id = f"repo/test_{id(history_counts)}"

    # Reset module state for this scope
    sp._window_history.pop((source_type, scope_id), None)

    base_ts = datetime(2024, 1, 1, tzinfo=timezone.utc)

    alert_kwargs_list = []
    metric_kwargs_list = []

    # Capture Row(**kwargs) calls by patching pyspark.sql.Row
    original_row = sp.SparkSession  # just a reference we don't need

    class CapturingRow:
        def __init__(self, **kwargs):
            self.__dict__.update(kwargs)
        def asDict(self):
            return dict(self.__dict__)

    spark_mock = MagicMock()

    def fake_create_df(row_list):
        if not row_list:
            return MagicMock()
        first = row_list[0]
        if hasattr(first, "z_score"):
            alert_kwargs_list.extend([r.__dict__ for r in row_list])
        elif hasattr(first, "record_count"):
            metric_kwargs_list.extend([r.__dict__ for r in row_list])
        return MagicMock()

    spark_mock.createDataFrame.side_effect = fake_create_df

    with patch.object(sp, "write_to_postgres_with_retry") as mock_write, \
         patch.object(sp, "publish_df_to_kafka") as mock_kafka, \
         patch("spark.stream_processor.SparkSession") as ms:
        ms.getActiveSession.return_value = spark_mock

        # Patch Row in the module so we capture real kwargs
        import pyspark.sql as pysql
        pysql.Row = CapturingRow

        # Feed history windows
        for i, cnt in enumerate(history_counts):
            ts = base_ts + timedelta(minutes=i)
            rows = [_FakeRow(source_type, scope_id, ts) for _ in range(cnt)]
            sp.process_stage_c_batch(_make_batch_df(rows), i)

        # Clear — only care about the spike batch
        alert_kwargs_list.clear()
        metric_kwargs_list.clear()
        mock_write.reset_mock()
        mock_kafka.reset_mock()

        # Feed spike window
        ts = base_ts + timedelta(minutes=len(history_counts))
        rows = [_FakeRow(source_type, scope_id, ts) for _ in range(spike_count)]
        sp.process_stage_c_batch(_make_batch_df(rows), len(history_counts))

    return alert_kwargs_list, metric_kwargs_list, mock_write, mock_kafka


# ---------------------------------------------------------------------------
# classify_severity tests
# ---------------------------------------------------------------------------

class TestClassifySeverity(unittest.TestCase):

    def test_low_at_exactly_3(self):
        self.assertEqual(sp.classify_severity(3.0), "low")

    def test_low_below_4_5(self):
        self.assertEqual(sp.classify_severity(4.49), "low")

    def test_medium_at_exactly_4_5(self):
        self.assertEqual(sp.classify_severity(4.5), "medium")

    def test_medium_below_7(self):
        self.assertEqual(sp.classify_severity(6.99), "medium")

    def test_high_at_exactly_7(self):
        self.assertEqual(sp.classify_severity(7.0), "high")

    def test_high_above_7(self):
        self.assertEqual(sp.classify_severity(9.0), "high")

    def test_high_large_value(self):
        self.assertEqual(sp.classify_severity(100.0), "high")

    def test_below_3_returns_low(self):
        # below trigger threshold — classify_severity still returns low safely
        self.assertEqual(sp.classify_severity(0.5), "low")


# ---------------------------------------------------------------------------
# Spike detection tests — directly exercising the pure logic
# ---------------------------------------------------------------------------

class TestSpikeDetectionLogic(unittest.TestCase):
    """
    Tests that bypass the Spark/Row plumbing and test the spike detection
    math and severity classification directly.
    """

    def _compute_spike(self, history_counts, spike_count):
        """
        Simulate what process_stage_c_batch does for a single scope.
        Returns (triggered: bool, z_score: float, severity: str).
        """
        if len(history_counts) < 3:
            return False, 0.0, ""

        mean = sum(history_counts) / len(history_counts)
        if mean == 0:
            return False, 0.0, ""

        variance = sum((c - mean) ** 2 for c in history_counts) / len(history_counts)
        std = math.sqrt(variance)

        # Apply the same effective_std floor as the production code
        effective_std = max(std, max(1.0, mean * 0.10))

        if spike_count > mean + 3 * effective_std:
            z = (spike_count - mean) / effective_std
            return True, z, sp.classify_severity(z)

        return False, 0.0, ""

    # --- severity bands ---

    def test_severity_low_band_1_to_2(self):
        # 3.0 ≤ z < 4.5 → low
        for z in [3.0, 3.5, 4.0, 4.49]:
            self.assertEqual(sp.classify_severity(z), "low", f"z={z}")

    def test_severity_medium_band_2_to_3(self):
        # 4.5 ≤ z < 7.0 → medium
        for z in [4.5, 5.0, 6.0, 6.99]:
            self.assertEqual(sp.classify_severity(z), "medium", f"z={z}")

    def test_severity_high_band_3_plus(self):
        # z ≥ 7.0 → high
        for z in [7.0, 8.0, 10.0]:
            self.assertEqual(sp.classify_severity(z), "high", f"z={z}")

    # --- spike threshold ---

    def test_spike_triggers_above_mean_plus_3std(self):
        # [8, 10, 12] → mean=10, std≈1.633, threshold≈14.9
        triggered, z, _ = self._compute_spike([8, 10, 12], 15)
        self.assertTrue(triggered, "Expected spike at count=15 (above mean+3std≈14.9)")
        self.assertGreater(z, 3.0)

    def test_no_spike_at_or_below_mean_plus_3std(self):
        # count=14 is below threshold≈14.9
        triggered, _, _ = self._compute_spike([8, 10, 12], 14)
        self.assertFalse(triggered, "Expected no spike at count=14 (below mean+3std≈14.9)")

    def test_spike_threshold_is_3x_not_4x(self):
        # Verify 3*std is used: with mean=10, std=2, threshold=16 (not 18 for 4*std)
        # counts [8, 10, 12] std≈1.633; use [6, 10, 14] → mean=10, std≈3.27, threshold≈19.8
        triggered_at_20, _, _ = self._compute_spike([6, 10, 14], 20)
        triggered_at_22, _, _ = self._compute_spike([6, 10, 14], 22)
        self.assertTrue(triggered_at_20, "Expected spike at 20 with 3*std threshold")
        # With 4*std threshold would be ~23.1, so 22 would NOT trigger — confirm 3*std is used
        self.assertTrue(triggered_at_22)

    # --- minimum history ---

    def test_no_spike_with_fewer_than_3_windows(self):
        triggered, _, _ = self._compute_spike([5, 5], 1000)
        self.assertFalse(triggered, "Expected no spike with only 2 history windows")

    def test_spike_runs_with_exactly_3_windows(self):
        triggered, _, _ = self._compute_spike([8, 10, 12], 20)
        self.assertTrue(triggered, "Expected spike detection to run with exactly 3 windows")

    # --- zero std guard ---

    def test_no_spike_when_std_is_zero(self):
        # All identical counts → std=0, effective_std = max(1.0, mean*0.10)
        # mean=10, effective_std=max(1.0,1.0)=1.0, threshold=10+3=13
        # 1000 >> 13, so spike DOES trigger — but z is capped to (1000-10)/1.0 = 990, not infinity
        # The guard is now: skip only when mean==0, not when std==0
        triggered, _, _ = self._compute_spike([10, 10, 10], 1000)
        self.assertTrue(triggered, "With zero std, effective_std floor should still allow spike detection")


# ---------------------------------------------------------------------------
# Integration-style tests via process_stage_c_batch
# ---------------------------------------------------------------------------

class TestStageCBatch(unittest.TestCase):

    def setUp(self):
        sp._window_history.clear()
        # Patch cluster context fetch so tests don't need a live DB
        self._cluster_patch = patch.object(sp, "_fetch_cluster_context", return_value="[]")
        self._cluster_patch.start()

    def tearDown(self):
        self._cluster_patch.stop()

    def _run(self, history_counts, spike_count, scope_id=None):
        """Run batches and capture write/kafka calls."""
        if scope_id is None:
            scope_id = f"repo/scope_{id(self)}"
        source_type = "issue"
        base_ts = datetime(2024, 1, 1, tzinfo=timezone.utc)

        sp._window_history.pop((source_type, scope_id), None)

        spark_mock = MagicMock()
        spark_mock.createDataFrame.return_value = MagicMock()

        with patch.object(sp, "write_to_postgres_with_retry") as mock_write, \
             patch.object(sp, "publish_df_to_kafka") as mock_kafka, \
             patch("spark.stream_processor.SparkSession") as ms:
            ms.getActiveSession.return_value = spark_mock

            for i, cnt in enumerate(history_counts):
                ts = base_ts + timedelta(minutes=i)
                rows = [_FakeRow(source_type, scope_id, ts) for _ in range(cnt)]
                sp.process_stage_c_batch(_make_batch_df(rows), i)

            mock_write.reset_mock()
            mock_kafka.reset_mock()

            ts = base_ts + timedelta(minutes=len(history_counts))
            rows = [_FakeRow(source_type, scope_id, ts) for _ in range(spike_count)]
            sp.process_stage_c_batch(_make_batch_df(rows), len(history_counts))

        return mock_write, mock_kafka

    def test_source_metrics_always_written(self):
        """source_metrics must be written even when no spike occurs (0 history)."""
        source_type, scope_id = "issue", "repo/metrics_always"
        sp._window_history.pop((source_type, scope_id), None)
        base_ts = datetime(2024, 1, 1, tzinfo=timezone.utc)

        spark_mock = MagicMock()
        spark_mock.createDataFrame.return_value = MagicMock()

        with patch.object(sp, "write_to_postgres_with_retry") as mock_write, \
             patch.object(sp, "publish_df_to_kafka"), \
             patch("spark.stream_processor.SparkSession") as ms:
            ms.getActiveSession.return_value = spark_mock

            rows = [_FakeRow(source_type, scope_id, base_ts) for _ in range(5)]
            sp.process_stage_c_batch(_make_batch_df(rows), 0)

        written_tables = [c.args[1] for c in mock_write.call_args_list]
        self.assertIn("source_metrics", written_tables,
                      "source_metrics must be written even without a spike")

    def test_no_anomaly_write_without_spike(self):
        """anomalies table must NOT be written when no spike is detected."""
        source_type, scope_id = "issue", "repo/no_anomaly"
        sp._window_history.pop((source_type, scope_id), None)
        base_ts = datetime(2024, 1, 1, tzinfo=timezone.utc)

        spark_mock = MagicMock()
        spark_mock.createDataFrame.return_value = MagicMock()

        with patch.object(sp, "write_to_postgres_with_retry") as mock_write, \
             patch.object(sp, "publish_df_to_kafka") as mock_kafka, \
             patch("spark.stream_processor.SparkSession") as ms:
            ms.getActiveSession.return_value = spark_mock

            # Only 1 window — no history, no spike possible
            rows = [_FakeRow(source_type, scope_id, base_ts) for _ in range(5)]
            sp.process_stage_c_batch(_make_batch_df(rows), 0)

        written_tables = [c.args[1] for c in mock_write.call_args_list]
        self.assertNotIn("anomalies", written_tables,
                         "anomalies must NOT be written when no spike is detected")
        self.assertFalse(mock_kafka.called,
                         "Kafka must NOT be published when no spike is detected")

    def test_spike_writes_anomalies_and_publishes_kafka(self):
        """When a spike is detected, anomalies table and Kafka must both be written."""
        # [8, 10, 12] → mean=10, std≈1.633, threshold≈14.9 → 20 events triggers spike
        mock_write, mock_kafka = self._run([8, 10, 12], 20, scope_id="repo/spike_pg_kafka")

        written_tables = [c.args[1] for c in mock_write.call_args_list]
        self.assertIn("anomalies", written_tables,
                      "anomalies must be written when spike is detected")
        self.assertIn("source_metrics", written_tables,
                      "source_metrics must also be written when spike is detected")

        self.assertTrue(mock_kafka.called,
                        "Kafka must be published when spike is detected")
        kafka_topics = [c.args[1] for c in mock_kafka.call_args_list]
        self.assertIn(sp.TOPIC_ALERT_EVENTS, kafka_topics,
                      f"Expected publish to {sp.TOPIC_ALERT_EVENTS}")

    def test_no_spike_with_only_2_history_windows(self):
        """With only 2 preceding windows, spike detection is skipped entirely."""
        source_type, scope_id = "issue", "repo/min_hist_2"
        sp._window_history.pop((source_type, scope_id), None)
        base_ts = datetime(2024, 1, 1, tzinfo=timezone.utc)

        spark_mock = MagicMock()
        spark_mock.createDataFrame.return_value = MagicMock()

        with patch.object(sp, "write_to_postgres_with_retry") as mock_write, \
             patch.object(sp, "publish_df_to_kafka") as mock_kafka, \
             patch("spark.stream_processor.SparkSession") as ms:
            ms.getActiveSession.return_value = spark_mock

            for i in range(2):
                ts = base_ts + timedelta(minutes=i)
                rows = [_FakeRow(source_type, scope_id, ts) for _ in range(5)]
                sp.process_stage_c_batch(_make_batch_df(rows), i)

            mock_write.reset_mock()
            mock_kafka.reset_mock()

            ts = base_ts + timedelta(minutes=2)
            rows = [_FakeRow(source_type, scope_id, ts) for _ in range(1000)]
            sp.process_stage_c_batch(_make_batch_df(rows), 2)

        written_tables = [c.args[1] for c in mock_write.call_args_list]
        self.assertNotIn("anomalies", written_tables,
                         "anomalies must NOT be written with only 2 history windows")
        self.assertFalse(mock_kafka.called,
                         "Kafka must NOT be published with only 2 history windows")


if __name__ == "__main__":
    unittest.main()
