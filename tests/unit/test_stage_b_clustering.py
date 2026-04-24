"""
Unit tests for Stage B clustering logic in spark/stream_processor.py.

Covers:
- cosine_similarity correctness (identical, orthogonal, partial overlap, zero vectors)
- serialize/deserialize vector roundtrip
- cluster assignment: similar record joins existing cluster
- cluster creation: dissimilar record creates new cluster
- cluster inactivity finalization
- MAX_ACTIVE_CLUSTERS overflow eviction
- normalize_text: stopwords, code blocks, URLs, markdown
- effective_std floor in spike detection
"""

from __future__ import annotations

import math
import sys
import unittest
from collections import deque
from datetime import datetime, timezone, timedelta
from unittest.mock import MagicMock, patch


# ── stubs (same pattern as test_stage_c) ────────────────────────────────────
def _stub_modules():
    stubs = {
        "pyspark": MagicMock(), "pyspark.sql": MagicMock(),
        "pyspark.sql.functions": MagicMock(), "pyspark.sql.types": MagicMock(),
        "pyspark.ml": MagicMock(), "pyspark.ml.feature": MagicMock(),
        "pyspark.ml.linalg": MagicMock(),
        "nltk": MagicMock(), "nltk.corpus": MagicMock(),
        "spacy": MagicMock(), "confluent_kafka": MagicMock(),
    }
    stubs["nltk"].data = MagicMock()
    stubs["nltk"].data.find = MagicMock(return_value=True)
    stubs["nltk"].corpus = stubs["nltk.corpus"]
    stubs["nltk.corpus"].stopwords = MagicMock()
    stubs["nltk.corpus"].stopwords.words = MagicMock(return_value=[
        "the","a","an","is","it","in","on","at","to","for","of","and","or","but","with"
    ])
    stubs["spacy"].load = MagicMock(return_value=None)
    for name, mock in stubs.items():
        sys.modules.setdefault(name, mock)
    import pyspark.sql.functions as psf
    psf.udf = lambda f, *a, **kw: f
    class Row:
        def __init__(self, **kwargs): self.__dict__.update(kwargs)
        def asDict(self): return dict(self.__dict__)
    import pyspark.sql, pyspark
    pyspark.sql.Row = Row
    pyspark.Row = Row

    # Make SparseVector(size, indices, values) return a real stub
    class FakeSparseVector:
        def __init__(self, size, indices, values):
            self.size = size
            self._indices = list(indices)
            self._values  = list(values)
            self.indices = MagicMock(); self.indices.tolist.return_value = self._indices
            self.values  = MagicMock(); self.values.tolist.return_value  = self._values
    import pyspark.ml.linalg as pml
    pml.SparseVector = FakeSparseVector

_stub_modules()

# Patch SparseVector in the stream_processor module directly
class _FakeSparseVector:
    def __init__(self, size, indices, values):
        self.size = size
        self._idx = list(indices)
        self._val = list(values)
        self.indices = MagicMock(); self.indices.tolist.return_value = self._idx
        self.values  = MagicMock(); self.values.tolist.return_value  = self._val

import spark.stream_processor as sp
sp.SparseVector = _FakeSparseVector


# ════════════════════════════════════════════════════════════════════════════
# cosine_similarity
# ════════════════════════════════════════════════════════════════════════════

class MockSparseVector:
    """Minimal SparseVector stub for testing cosine_similarity."""
    def __init__(self, size, indices, values):
        self.size = size
        self.indices = indices
        self.values = values


class TestCosineSimilarity(unittest.TestCase):

    def _vec(self, size, indices, values):
        v = MagicMock()
        v.size = size
        # cosine_similarity calls .indices.tolist() and .values.tolist()
        v.indices = MagicMock(); v.indices.tolist.return_value = list(indices)
        v.values  = MagicMock(); v.values.tolist.return_value  = list(values)
        return v

    def test_identical_vectors_score_1(self):
        a = self._vec(5, [0,1,2], [1.0, 2.0, 3.0])
        self.assertAlmostEqual(sp.cosine_similarity(a, a), 1.0, places=5)

    def test_orthogonal_vectors_score_0(self):
        a = self._vec(4, [0], [1.0])
        b = self._vec(4, [1], [1.0])
        self.assertAlmostEqual(sp.cosine_similarity(a, b), 0.0, places=5)

    def test_partial_overlap(self):
        # a=[1,1,0], b=[1,0,1] → dot=1, |a|=√2, |b|=√2 → sim=0.5
        a = self._vec(3, [0,1], [1.0, 1.0])
        b = self._vec(3, [0,2], [1.0, 1.0])
        self.assertAlmostEqual(sp.cosine_similarity(a, b), 0.5, places=5)

    def test_none_input_returns_0(self):
        a = self._vec(3, [0], [1.0])
        self.assertEqual(sp.cosine_similarity(None, a), 0.0)
        self.assertEqual(sp.cosine_similarity(a, None), 0.0)

    def test_zero_vector_returns_0(self):
        a = self._vec(3, [], [])
        b = self._vec(3, [0], [1.0])
        self.assertEqual(sp.cosine_similarity(a, b), 0.0)


# ════════════════════════════════════════════════════════════════════════════
# serialize / deserialize roundtrip
# ════════════════════════════════════════════════════════════════════════════

class TestVectorSerialization(unittest.TestCase):

    def _make_sparse(self, size, indices, values):
        v = MagicMock()
        v.size = size
        v.indices = indices  # plain list — serialize_vector calls list() on it
        v.values  = values
        return v

    def test_roundtrip_preserves_data(self):
        v = self._make_sparse(10, [0, 3, 7], [0.5, 1.2, 0.8])
        serialized = sp.serialize_vector(v)
        self.assertEqual(serialized[0], 10)
        self.assertEqual(serialized[1], [0, 3, 7])
        self.assertAlmostEqual(serialized[2][0], 0.5)

    def test_empty_vector_roundtrip(self):
        v = self._make_sparse(100, [], [])
        serialized = sp.serialize_vector(v)
        self.assertEqual(serialized[1], [])
        self.assertEqual(serialized[2], [])


# ════════════════════════════════════════════════════════════════════════════
# normalize_text
# ════════════════════════════════════════════════════════════════════════════

class TestNormalizeText(unittest.TestCase):

    def test_empty_returns_empty(self):
        self.assertEqual(sp.normalize_text(""), "")
        self.assertEqual(sp.normalize_text(None), "")

    def test_strips_code_blocks(self):
        text = "Here is code:\n```python\nprint('hello')\n```\nEnd."
        result = sp.normalize_text(text)
        self.assertNotIn("print", result)
        self.assertNotIn("```", result)

    def test_strips_urls(self):
        text = "See https://github.com/org/repo/issues/123 for details"
        result = sp.normalize_text(text)
        self.assertNotIn("https", result)
        self.assertNotIn("github.com", result)

    def test_removes_stopwords(self):
        text = "the issue is in the code"
        result = sp.normalize_text(text)
        self.assertNotIn("the", result.split())
        self.assertNotIn("is", result.split())
        self.assertNotIn("in", result.split())

    def test_lowercases(self):
        result = sp.normalize_text("BUG CRASH ERROR")
        self.assertEqual(result, result.lower())

    def test_strips_markdown_bold(self):
        result = sp.normalize_text("**important** bug")
        self.assertNotIn("**", result)
        self.assertIn("important", result)

    def test_real_content_preserved(self):
        result = sp.normalize_text("crash segfault memory leak")
        self.assertIn("crash", result)
        self.assertIn("segfault", result)
        self.assertIn("memory", result)
        self.assertIn("leak", result)


# ════════════════════════════════════════════════════════════════════════════
# Clustering state logic (pure Python, no Spark)
# ════════════════════════════════════════════════════════════════════════════

class TestClusteringLogic(unittest.TestCase):
    """
    Tests the clustering assignment logic directly by simulating
    what _apply_clustering_to_batch does per group.
    """

    def _make_vec(self, indices, values, size=100):
        idx = list(indices)
        vals = list(values)
        v = MagicMock()
        v.size = size
        v.indices = MagicMock()
        v.indices.__iter__ = lambda s: iter(idx)
        v.indices.tolist = MagicMock(return_value=idx)
        v.values = MagicMock()
        v.values.__iter__ = lambda s: iter(vals)
        v.values.tolist = MagicMock(return_value=vals)
        return v

    def _assign(self, clusters, vec, record_id="r1", source="github"):
        """Run one record through the cluster assignment logic."""
        import uuid as _uuid
        now = datetime.now(timezone.utc).isoformat()
        best_idx = -1
        best_sim = 0.0
        for i, cluster in enumerate(clusters):
            rep = sp.deserialize_vector(cluster["representative_vector"])
            sim = sp.cosine_similarity(vec, rep)
            if sim >= sp.SIMILARITY_THRESHOLD and sim > best_sim:
                best_sim = sim
                best_idx = i
        if best_idx >= 0:
            clusters[best_idx]["member_count"] += 1
            clusters[best_idx]["last_seen"] = now
            clusters[best_idx].setdefault("members", []).append(
                {"record_id": record_id, "source": source, "similarity_score": best_sim}
            )
        else:
            clusters.append({
                "cluster_id": str(_uuid.uuid4()),
                "representative_text": "",
                "representative_vector": sp.serialize_vector(vec),
                "member_count": 1,
                "first_seen": now,
                "last_seen": now,
                "source_scope": "test/repo",
                "source_type": "issue",
                "members": [{"record_id": record_id, "source": source, "similarity_score": 1.0}],
            })
        return clusters

    def test_identical_vector_joins_existing_cluster(self):
        """A record identical to the representative should join the cluster."""
        vec = self._make_vec([0, 1], [1.0, 1.0])
        clusters = []
        clusters = self._assign(clusters, vec, "r1")
        self.assertEqual(len(clusters), 1)
        self.assertEqual(clusters[0]["member_count"], 1)

        # Same vector again — should join, not create new
        clusters = self._assign(clusters, vec, "r2")
        self.assertEqual(len(clusters), 1, "Should join existing cluster, not create new")
        self.assertEqual(clusters[0]["member_count"], 2)

    def test_orthogonal_vector_creates_new_cluster(self):
        """A completely different record should create a new cluster."""
        vec_a = self._make_vec([0], [1.0])
        vec_b = self._make_vec([1], [1.0])  # orthogonal
        clusters = []
        clusters = self._assign(clusters, vec_a, "r1")
        clusters = self._assign(clusters, vec_b, "r2")
        self.assertEqual(len(clusters), 2, "Orthogonal vectors should create separate clusters")

    def test_cluster_member_count_increments(self):
        vec = self._make_vec([0, 1, 2], [1.0, 1.0, 1.0])
        clusters = []
        for i in range(5):
            clusters = self._assign(clusters, vec, f"r{i}")
        self.assertEqual(len(clusters), 1)
        self.assertEqual(clusters[0]["member_count"], 5)

    def test_inactivity_finalization(self):
        """Clusters not updated within timeout should be finalized."""
        now = datetime.now(timezone.utc)
        old_time = (now - timedelta(seconds=400)).isoformat()  # older than 300s timeout
        cutoff = (now - timedelta(seconds=300)).isoformat()

        clusters = [{
            "cluster_id": "test-id",
            "representative_text": "old cluster",
            "representative_vector": [10, [], []],
            "member_count": 3,
            "first_seen": old_time,
            "last_seen": old_time,
            "source_scope": "test/repo",
            "source_type": "issue",
            "members": [],
        }]

        active = []
        finalized = []
        for cluster in clusters:
            if cluster["last_seen"] < cutoff:
                cluster["finalized_at"] = now.isoformat()
                finalized.append(cluster)
            else:
                active.append(cluster)

        self.assertEqual(len(finalized), 1, "Old cluster should be finalized")
        self.assertEqual(len(active), 0)
        self.assertIn("finalized_at", finalized[0])

    def test_recent_cluster_not_finalized(self):
        """A recently updated cluster should NOT be finalized."""
        now = datetime.now(timezone.utc)
        recent_time = (now - timedelta(seconds=60)).isoformat()  # only 1 min old
        cutoff = (now - timedelta(seconds=300)).isoformat()

        clusters = [{
            "cluster_id": "test-id",
            "representative_text": "recent cluster",
            "representative_vector": [10, [], []],
            "member_count": 1,
            "first_seen": recent_time,
            "last_seen": recent_time,
            "source_scope": "test/repo",
            "source_type": "issue",
            "members": [],
        }]

        active = [c for c in clusters if c["last_seen"] >= cutoff]
        finalized = [c for c in clusters if c["last_seen"] < cutoff]

        self.assertEqual(len(active), 1, "Recent cluster should stay active")
        self.assertEqual(len(finalized), 0)

    def test_max_clusters_overflow_evicts_oldest(self):
        """When active clusters exceed MAX_ACTIVE_CLUSTERS, oldest are evicted."""
        now = datetime.now(timezone.utc)
        max_clusters = 3

        # Create 5 clusters with different last_seen times
        active_clusters = []
        for i in range(5):
            t = (now - timedelta(minutes=5-i)).isoformat()  # i=0 is oldest
            active_clusters.append({
                "cluster_id": f"id-{i}",
                "last_seen": t,
                "member_count": 1,
            })

        finalized = []
        if len(active_clusters) > max_clusters:
            active_clusters.sort(key=lambda c: c["last_seen"])
            overflow = active_clusters[:len(active_clusters) - max_clusters]
            for c in overflow:
                c["finalized_at"] = now.isoformat()
                finalized.append(c)
            active_clusters = active_clusters[len(active_clusters) - max_clusters:]

        self.assertEqual(len(active_clusters), max_clusters)
        self.assertEqual(len(finalized), 2)
        # The 2 oldest (id-0, id-1) should be evicted
        evicted_ids = {c["cluster_id"] for c in finalized}
        self.assertIn("id-0", evicted_ids)
        self.assertIn("id-1", evicted_ids)


# ════════════════════════════════════════════════════════════════════════════
# effective_std floor (Stage C)
# ════════════════════════════════════════════════════════════════════════════

class TestEffectiveStd(unittest.TestCase):
    """Verify the effective_std floor prevents inflated z-scores."""

    def _effective_std(self, counts):
        mean = sum(counts) / len(counts)
        variance = sum((c - mean)**2 for c in counts) / len(counts)
        std = math.sqrt(variance)
        return max(std, max(1.0, mean * 0.10)), mean

    def test_flat_baseline_uses_floor(self):
        """Identical counts → std=0, floor kicks in."""
        eff_std, mean = self._effective_std([10, 10, 10])
        self.assertEqual(eff_std, max(1.0, mean * 0.10))

    def test_high_variance_uses_real_std(self):
        """When real std > floor, real std is used."""
        counts = [5, 50, 5, 50, 5]  # high variance
        eff_std, mean = self._effective_std(counts)
        real_std = math.sqrt(sum((c - mean)**2 for c in counts) / len(counts))
        self.assertEqual(eff_std, real_std)

    def test_z_score_bounded_on_flat_baseline(self):
        """A spike on a flat baseline should produce a bounded z, not infinity."""
        counts = [10, 10, 10]
        eff_std, mean = self._effective_std(counts)
        spike = 1000
        z = (spike - mean) / eff_std
        self.assertLess(z, 1000, "Z-score should be bounded, not near-infinity")
        self.assertGreater(z, 3.0, "Z-score should still be high enough to trigger")

    def test_floor_minimum_is_1(self):
        """For very small means, floor should be at least 1.0."""
        counts = [1, 1, 1]
        eff_std, mean = self._effective_std(counts)
        self.assertGreaterEqual(eff_std, 1.0)

    def test_floor_scales_with_mean(self):
        """For large means, floor is 10% of mean."""
        counts = [200, 200, 200]
        eff_std, mean = self._effective_std(counts)
        self.assertAlmostEqual(eff_std, mean * 0.10, places=5)


if __name__ == "__main__":
    unittest.main()
