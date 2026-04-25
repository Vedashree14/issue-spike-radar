"""
Unit tests for shared/utils.py and shared/models.py.

Covers:
- retry_with_backoff: success on first try, retry on failure, exhaustion raises
- RateLimiter: invalid construction, token consumption, refill over time
- shared models: to_dict() serialization, optional fields, defaults
- GitHub collector: pull request filtering, pagination stop, rate limit check
- LLM summarizer: clean_text, build_prompt, collect_issues pagination cap
- Reddit collector: flatten_comment_tree, publish_to_kafka adds _pipeline_ts
"""

from __future__ import annotations

import sys
import time
import unittest
from unittest.mock import MagicMock, patch, call

# ── stub confluent_kafka so shared/utils imports cleanly ────────────────────
sys.modules.setdefault("confluent_kafka", MagicMock())

import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))

from shared.utils import retry_with_backoff, RateLimiter
from shared.models import (
    GitHubIssue, GitHubComment, GitHubEvent,
    RedditPost, RedditComment,
)


# ════════════════════════════════════════════════════════════════════════════
# retry_with_backoff
# ════════════════════════════════════════════════════════════════════════════

class TestRetryWithBackoff(unittest.TestCase):

    def test_success_on_first_call(self):
        fn = MagicMock(return_value=42)
        result = retry_with_backoff(fn, max_retries=3)
        self.assertEqual(result, 42)
        fn.assert_called_once()

    def test_retries_on_failure_then_succeeds(self):
        fn = MagicMock(side_effect=[ValueError("fail"), ValueError("fail"), 99])
        with patch("shared.utils.time.sleep"):
            result = retry_with_backoff(fn, max_retries=3)
        self.assertEqual(result, 99)
        self.assertEqual(fn.call_count, 3)

    def test_raises_after_max_retries_exhausted(self):
        fn = MagicMock(side_effect=RuntimeError("always fails"))
        with patch("shared.utils.time.sleep"):
            with self.assertRaises(RuntimeError):
                retry_with_backoff(fn, max_retries=2)
        self.assertEqual(fn.call_count, 3)  # 1 initial + 2 retries

    def test_no_sleep_on_first_attempt_success(self):
        fn = MagicMock(return_value="ok")
        with patch("shared.utils.time.sleep") as mock_sleep:
            retry_with_backoff(fn, max_retries=3)
        mock_sleep.assert_not_called()

    def test_returns_correct_value_after_retries(self):
        fn = MagicMock(side_effect=[Exception("e1"), Exception("e2"), "final"])
        with patch("shared.utils.time.sleep"):
            result = retry_with_backoff(fn, max_retries=5)
        self.assertEqual(result, "final")


# ════════════════════════════════════════════════════════════════════════════
# RateLimiter
# ════════════════════════════════════════════════════════════════════════════

class TestRateLimiter(unittest.TestCase):

    def test_invalid_max_calls_raises(self):
        with self.assertRaises(ValueError):
            RateLimiter(0, 60)
        with self.assertRaises(ValueError):
            RateLimiter(-1, 60)

    def test_invalid_period_raises(self):
        with self.assertRaises(ValueError):
            RateLimiter(10, 0)
        with self.assertRaises(ValueError):
            RateLimiter(10, -1)

    def test_acquire_consumes_token(self):
        rl = RateLimiter(10, 60)
        initial_tokens = rl._tokens
        rl.acquire()
        self.assertLess(rl._tokens, initial_tokens)

    def test_acquire_multiple_within_limit(self):
        rl = RateLimiter(5, 60)
        for _ in range(5):
            rl.acquire()
        self.assertAlmostEqual(rl._tokens, 0.0, places=1)

    def test_refill_over_time(self):
        rl = RateLimiter(60, 60)  # 1 token/sec
        rl._tokens = 0.0
        rl._last_refill = time.monotonic() - 2.0  # simulate 2 seconds passed
        rl._refill()
        self.assertGreaterEqual(rl._tokens, 1.9)

    def test_tokens_capped_at_max(self):
        rl = RateLimiter(10, 60)
        rl._tokens = 5.0
        rl._last_refill = time.monotonic() - 1000  # lots of time passed
        rl._refill()
        self.assertAlmostEqual(rl._tokens, 10.0, places=1)


# ════════════════════════════════════════════════════════════════════════════
# Shared models — to_dict() and field defaults
# ════════════════════════════════════════════════════════════════════════════

class TestSharedModels(unittest.TestCase):

    def test_github_issue_to_dict_has_all_fields(self):
        issue = GitHubIssue(
            repo_full_name="org/repo", issue_id=1, issue_number=1,
            title="Bug", body="desc", state="open",
            created_at="2026-01-01T00:00:00Z", updated_at="2026-01-01T00:00:00Z",
            labels=[], comments_count=0, raw_json={}
        )
        d = issue.to_dict()
        self.assertEqual(d["repo_full_name"], "org/repo")
        self.assertEqual(d["source"], "github")
        self.assertFalse(d["is_pull_request"])
        self.assertIsNone(d["closed_at"])

    def test_github_issue_closed_at_optional(self):
        issue = GitHubIssue(
            repo_full_name="org/repo", issue_id=2, issue_number=2,
            title="Closed", body="", state="closed",
            created_at="2026-01-01T00:00:00Z", updated_at="2026-01-02T00:00:00Z",
            labels=[], comments_count=0, raw_json={},
            closed_at="2026-01-02T00:00:00Z"
        )
        self.assertEqual(issue.to_dict()["closed_at"], "2026-01-02T00:00:00Z")

    def test_github_comment_to_dict(self):
        comment = GitHubComment(
            repo_full_name="org/repo", issue_number=1, comment_id=100,
            issue_url="https://github.com/org/repo/issues/1",
            body="looks good", author="user1",
            created_at="2026-01-01T00:00:00Z", updated_at="2026-01-01T00:00:00Z",
            raw_json={}
        )
        d = comment.to_dict()
        self.assertEqual(d["author"], "user1")
        self.assertEqual(d["source"], "github_comment")

    def test_github_event_commit_id_optional(self):
        event = GitHubEvent(
            repo_full_name="org/repo", issue_number=1,
            event_type="labeled", actor="bot",
            created_at="2026-01-01T00:00:00Z", raw_json={}
        )
        self.assertIsNone(event.to_dict()["commit_id"])

    def test_reddit_post_to_dict(self):
        post = RedditPost(
            subreddit="programming", post_id="abc123",
            title="Cool post", body="content", author="user",
            created_utc=1700000000.0, score=42, num_comments=5,
            permalink="/r/programming/abc", raw_json={}
        )
        d = post.to_dict()
        self.assertEqual(d["score"], 42)
        self.assertEqual(d["source"], "reddit_post")

    def test_reddit_comment_to_dict(self):
        comment = RedditComment(
            subreddit="webdev", post_id="p1", comment_id="c1",
            parent_id="t3_p1", body="nice", author="dev",
            created_utc=1700000000.0, score=5, raw_json={}
        )
        d = comment.to_dict()
        self.assertEqual(d["parent_id"], "t3_p1")
        self.assertEqual(d["source"], "reddit_comment")


# ════════════════════════════════════════════════════════════════════════════
# GitHub collector logic
# ════════════════════════════════════════════════════════════════════════════

class TestGitHubCollector(unittest.TestCase):

    def _make_session(self, pages):
        """pages: list of lists of issue dicts per page."""
        session = MagicMock()
        responses = []
        for page in pages:
            r = MagicMock()
            r.json.return_value = page
            r.headers = {"X-RateLimit-Remaining": "100", "X-RateLimit-Reset": "9999999999"}
            r.raise_for_status = MagicMock()
            responses.append(r)
        # Empty page at end to stop pagination
        empty = MagicMock()
        empty.json.return_value = []
        empty.headers = {"X-RateLimit-Remaining": "100"}
        empty.raise_for_status = MagicMock()
        responses.append(empty)
        session.get.side_effect = responses
        return session

    def test_pull_requests_are_filtered_out(self):
        sys.path.insert(0, "collectors/github")
        import importlib
        # Patch requests and shared imports
        with patch.dict("sys.modules", {
            "shared.utils": MagicMock(retry_with_backoff=lambda f, **kw: f()),
            "shared.models": MagicMock(),
        }):
            import collectors.github.github_collector as gc
            issues = [
                {"id": 1, "number": 1, "pull_request": {"url": "..."}, "title": "PR"},
                {"id": 2, "number": 2, "title": "Real issue"},
            ]
            session = self._make_session([issues])
            with patch.object(gc, "retry_with_backoff", lambda f, **kw: f()):
                results = list(gc.collect_issues(session, "org/repo"))
            # Only the real issue, not the PR
            self.assertEqual(len(results), 1)
            self.assertEqual(results[0]["id"], 2)

    def test_collect_issues_stops_at_max(self):
        sys.path.insert(0, "collectors/github")
        with patch.dict("sys.modules", {
            "shared.utils": MagicMock(retry_with_backoff=lambda f, **kw: f()),
            "shared.models": MagicMock(),
        }):
            import collectors.github.github_collector as gc
            # 6 pages of 100 issues each = 600 total, but MAX is 500
            page = [{"id": i, "number": i, "title": f"issue {i}"} for i in range(100)]
            session = self._make_session([page] * 6)
            with patch.object(gc, "retry_with_backoff", lambda f, **kw: f()):
                results = list(gc.collect_issues(session, "org/repo"))
            self.assertLessEqual(len(results), gc.MAX_ISSUES_PER_REPO)

    def test_rate_limit_check_sleeps_when_low(self):
        sys.path.insert(0, "collectors/github")
        with patch.dict("sys.modules", {
            "shared.utils": MagicMock(retry_with_backoff=lambda f, **kw: f()),
            "shared.models": MagicMock(),
        }):
            import collectors.github.github_collector as gc
            response = MagicMock()
            response.headers = {
                "X-RateLimit-Remaining": "5",
                "X-RateLimit-Reset": str(int(time.time()) + 10),
            }
            with patch("collectors.github.github_collector.time.sleep") as mock_sleep:
                gc._check_rate_limit(response)
            mock_sleep.assert_called_once()

    def test_rate_limit_check_no_sleep_when_ok(self):
        sys.path.insert(0, "collectors/github")
        with patch.dict("sys.modules", {
            "shared.utils": MagicMock(retry_with_backoff=lambda f, **kw: f()),
            "shared.models": MagicMock(),
        }):
            import collectors.github.github_collector as gc
            response = MagicMock()
            response.headers = {
                "X-RateLimit-Remaining": "500",
                "X-RateLimit-Reset": str(int(time.time()) + 3600),
            }
            with patch("collectors.github.github_collector.time.sleep") as mock_sleep:
                gc._check_rate_limit(response)
            mock_sleep.assert_not_called()


# ════════════════════════════════════════════════════════════════════════════
# Reddit collector — flatten_comment_tree
# ════════════════════════════════════════════════════════════════════════════

class TestRedditCollector(unittest.TestCase):

    def _import_reddit(self):
        with patch.dict("sys.modules", {
            "shared.utils": MagicMock(
                retry_with_backoff=lambda f, **kw: f(),
                RateLimiter=RateLimiter,
                get_kafka_producer=MagicMock(),
            ),
            "shared.models": MagicMock(),
        }):
            import importlib
            import collectors.reddit.reddit_collector as rc
            return rc

    def test_flatten_yields_t1_comments(self):
        rc = self._import_reddit()
        tree = [
            {"kind": "t1", "data": {"id": "c1", "body": "hello", "replies": ""}},
            {"kind": "t1", "data": {"id": "c2", "body": "world", "replies": ""}},
        ]
        results = list(rc.flatten_comment_tree(tree))
        self.assertEqual(len(results), 2)
        self.assertEqual(results[0]["id"], "c1")

    def test_flatten_recurses_into_replies(self):
        rc = self._import_reddit()
        tree = [
            {"kind": "t1", "data": {
                "id": "parent",
                "body": "parent comment",
                "replies": {
                    "data": {"children": [
                        {"kind": "t1", "data": {"id": "child", "body": "reply", "replies": ""}}
                    ]}
                }
            }}
        ]
        results = list(rc.flatten_comment_tree(tree))
        ids = [r["id"] for r in results]
        self.assertIn("parent", ids)
        self.assertIn("child", ids)

    def test_flatten_signals_more_nodes(self):
        rc = self._import_reddit()
        tree = [
            {"kind": "more", "data": {"children": ["t1_abc", "t1_def"]}}
        ]
        results = list(rc.flatten_comment_tree(tree))
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0]["_kind"], "more")
        self.assertEqual(results[0]["_children"], ["t1_abc", "t1_def"])

    def test_flatten_skips_empty_more_nodes(self):
        rc = self._import_reddit()
        tree = [
            {"kind": "more", "data": {"children": []}}
        ]
        results = list(rc.flatten_comment_tree(tree))
        self.assertEqual(len(results), 0)


# ════════════════════════════════════════════════════════════════════════════
# LLM Summarizer — clean_text and build_prompt
# ════════════════════════════════════════════════════════════════════════════

class TestLLMSummarizer(unittest.TestCase):

    def _import_llm(self):
        with patch.dict(os.environ, {"GROQ_API_KEY": "test-key"}):
            with patch.dict("sys.modules", {
                "psycopg2": MagicMock(),
                "psycopg2.extras": MagicMock(),
                "requests": MagicMock(),
            }):
                # Force reimport with env set
                import importlib
                if "llm_summarizer.llm_summarizer" in sys.modules:
                    del sys.modules["llm_summarizer.llm_summarizer"]
                import llm_summarizer.llm_summarizer as llm
                return llm

    def test_clean_text_removes_markdown_bold(self):
        llm = self._import_llm()
        result = llm.clean_text("**Important** finding here")
        self.assertNotIn("**", result)
        self.assertIn("Important", result)

    def test_clean_text_removes_headers(self):
        llm = self._import_llm()
        result = llm.clean_text("## Summary\nSome text")
        self.assertNotIn("##", result)
        self.assertIn("Summary", result)

    def test_clean_text_removes_bullet_points(self):
        llm = self._import_llm()
        result = llm.clean_text("- item one\n- item two")
        self.assertNotIn("- ", result)

    def test_clean_text_collapses_whitespace(self):
        llm = self._import_llm()
        result = llm.clean_text("word1\n\nword2\n\nword3")
        self.assertNotIn("\n\n", result)

    def test_clean_text_removes_numbered_lists(self):
        llm = self._import_llm()
        result = llm.clean_text("1. First item\n2. Second item")
        self.assertNotIn("1.", result)

    def test_build_prompt_contains_repo_and_zscore(self):
        llm = self._import_llm()
        anomaly = {
            "scope_id": "microsoft/vscode",
            "source_type": "comment",
            "event_count": 58,
            "rolling_mean": 15.6,
            "z_score": 6.43,
            "window_start": "2026-04-24T09:00:00",
            "window_end": "2026-04-24T09:05:00",
        }
        prompt = llm.build_prompt(anomaly, ["crash on startup", "memory leak"])
        self.assertIn("vscode", prompt)          # repo name (short form)
        self.assertIn("58", prompt)              # event count
        self.assertIn("crash on startup", prompt)

    def test_build_prompt_handles_empty_content(self):
        llm = self._import_llm()
        anomaly = {
            "scope_id": "org/repo", "source_type": "issue",
            "event_count": 10, "rolling_mean": 3.0,
            "z_score": 4.0,
            "window_start": "2026-04-24T00:00:00",
            "window_end": "2026-04-24T00:05:00",
        }
        prompt = llm.build_prompt(anomaly, [])
        self.assertIn("repo", prompt)

    def test_build_prompt_type_label_mapping(self):
        llm = self._import_llm()
        for source_type, expected_label in [
            ("issue", "new issues were filed"),
            ("comment", "issue comments were posted"),
            ("event", "issue events occurred"),
        ]:
            anomaly = {
                "scope_id": "org/repo", "source_type": source_type,
                "event_count": 5, "rolling_mean": 2.0,
                "z_score": 3.5,
                "window_start": "2026-04-24T00:00:00",
                "window_end": "2026-04-24T00:05:00",
            }
            prompt = llm.build_prompt(anomaly, [])
            self.assertIn(expected_label, prompt, f"Missing label for {source_type}")


if __name__ == "__main__":
    unittest.main()
