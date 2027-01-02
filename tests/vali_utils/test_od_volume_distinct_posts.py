"""On-demand volume counts distinct posts, and every row that is paid for can be sampled.

Runs the real `_validate_od_submission` and the real format / request checks on an
upload served over HTTP. Only the live re-fetch is replaced: it knows which post
IDs exist.
"""

import asyncio
import datetime as dt
import http.server
import json
import random
import threading
import types
import unittest

from common.api_client import OnDemandJob, OnDemandJobSubmission, OnDemandMinerUpload
from scraping.reddit.model import RedditContent, RedditDataType
from scraping.x.model import XContent
from vali_utils.miner_evaluator import MinerEvaluator
from vali_utils.on_demand.on_demand_validation import OnDemandValidator
from vali_utils.url_normalizer import od_post_key

NOW = dt.datetime.now(dt.timezone.utc).replace(microsecond=0)
POSTED = NOW - dt.timedelta(days=1)
LIMIT = 100
FIRST_ID = 2137000000000000000
X_METADATA = dict(
    user_id="1", user_display_name="Alice", user_verified=False, user_blue_verified=False,
    user_followers_count=1, user_following_count=1, is_reply=False, is_quote=False,
    conversation_id="1", language="en", like_count=1, retweet_count=1, reply_count=1,
    quote_count=1, view_count=100, bookmark_count=1,
)


def x_entity(tweet_id, uri=None, text="bittensor news"):
    url = uri or f"https://x.com/alice/status/{tweet_id}"
    content = XContent(
        username="@alice", text=text, url=url, timestamp=POSTED,
        tweet_hashtags=[], tweet_id=str(tweet_id), scraped_at=NOW, **X_METADATA,
    )
    return XContent.to_data_entity(content)


def reddit_entity(comment_id, subreddit="bittensor_", slug="title"):
    url = f"https://www.reddit.com/r/{subreddit}/comments/abc123/{slug}/{comment_id}/"
    content = RedditContent(
        id=f"t1_{comment_id}", url=url, username="alice", communityName="r/bittensor_",
        body="bittensor news", createdAt=POSTED, dataType=RedditDataType.COMMENT,
        parentId="t3_abc123", scrapedAt=NOW, is_nsfw=False, score=1, upvote_ratio=1.0,
        num_comments=0,
    )
    return RedditContent.to_data_entity(content)


class Served:
    """Serves one upload body, like the presigned URL does."""

    def __init__(self, body):
        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        self.httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.httpd.server_port}/upload.json"

    def close(self):
        self.httpd.shutdown()
        self.httpd.server_close()


class OdVolumeDistinctPostsTest(unittest.TestCase):
    def setUp(self):
        random.seed(13)
        self.refetched = []
        self.evaluator = MinerEvaluator.__new__(MinerEvaluator)
        self.evaluator.metagraph = types.SimpleNamespace(hotkeys=["hk"] * 10)
        self.validator = OnDemandValidator(self.evaluator)
        self.evaluator.on_demand_validator = self.validator

    def validate(self, entities, platform="x", runs=1, exists=lambda uri: True):
        async def refetch(ctx, entity, post_id):
            self.refetched.append(entity.uri)
            return exists(entity.uri)

        self.validator._validate_with_scraper = refetch
        job = OnDemandJob(
            id="job", created_at=NOW - dt.timedelta(minutes=5), expire_at=NOW,
            job={"platform": platform, "keywords": ["bittensor"]}, limit=LIMIT,
        )
        body = OnDemandMinerUpload(data_entities=entities).model_dump_json().encode()
        served = Served(body)
        self.addCleanup(served.close)
        submission = OnDemandJobSubmission(
            job_id="job", s3_presigned_url=served.url, s3_content_length=len(body)
        )

        async def go():
            return [
                await self.evaluator._validate_od_submission(7, "hk", job, submission, "job")
                for _ in range(runs)
            ]

        return asyncio.run(go())

    def volume(self, rows):
        return self.validator.calculate_ondemand_reward_multipliers(
            NOW, NOW, rows, LIMIT
        )[1]

    def test_over_delivery_of_distinct_posts_keeps_the_full_bonus(self):
        rows = [x_entity(FIRST_ID + i) for i in range(600)]
        self.assertEqual(self.validate(rows), [(True, 600)])
        self.assertEqual(self.volume(600), 1.25)

    def test_identical_copies_add_no_volume(self):
        rows = [x_entity(FIRST_ID + i % LIMIT) for i in range(600)]
        self.assertEqual(self.validate(rows), [(True, LIMIT)])
        self.assertEqual(self.volume(LIMIT), 1.0)

    def test_x_copies_with_another_url_or_text_add_no_volume(self):
        spellings = [
            "https://x.com/alice/status/{}",
            "https://twitter.com/alice/status/{}",
            "https://x.com/ALICE/status/{}?s=20",
            "https://x.com/someone_else/status/{}",
            "https://mobile.x.com/alice/status/{}/photo/1",
            "https://x.com/i/web/status/{}#copy",
        ]
        rows = [
            x_entity(FIRST_ID + i, s.format(FIRST_ID + i), f"bittensor news {n}")
            for n, s in enumerate(spellings)
            for i in range(LIMIT)
        ]
        self.assertEqual(self.validate(rows), [(True, LIMIT)])

    def test_reddit_copies_with_another_subreddit_or_slug_add_no_volume(self):
        rows = [
            reddit_entity(f"c{i:05d}", subreddit, slug)
            for subreddit, slug in (("bittensor_", "title"), ("other", "title"), ("bittensor_", "x"))
            for i in range(LIMIT)
        ]
        self.assertEqual(self.validate(rows, platform="reddit"), [(True, LIMIT)])

    def test_copies_do_not_fill_a_short_answer_up_to_the_limit(self):
        rows = [x_entity(FIRST_ID + i % 40) for i in range(LIMIT)]
        self.assertEqual(self.validate(rows), [(True, 40)])

    def test_invented_posts_beyond_the_limit_are_sampled(self):
        rows = [x_entity(FIRST_ID + i) for i in range(600)]
        real = {r.uri for r in rows[:LIMIT]}
        results = self.validate(rows, runs=40, exists=lambda uri: uri in real)
        failed = sum(passed is False for passed, _ in results)
        # 500 of the 600 rows do not exist: expect about 33 of 40 to fail.
        self.assertGreater(failed, 24)
        self.assertTrue(set(self.refetched) - real)

    def test_rows_beyond_the_limit_must_match_the_request(self):
        rows = [x_entity(FIRST_ID + i) for i in range(LIMIT)]
        rows += [x_entity(FIRST_ID + i, text="unrelated") for i in range(LIMIT, 600)]
        results = self.validate(rows, runs=20)
        self.assertGreater(sum(passed is False for passed, _ in results), 16)

    def test_padding_with_invented_posts_never_pays_on_average(self):
        # One re-fetch fails with probability fake / rows.
        for rows in range(LIMIT + 1, 1001):
            self.assertLess(LIMIT / rows * self.volume(rows), self.volume(LIMIT))


class OdPostKeyTest(unittest.TestCase):
    def test_different_posts_keep_different_keys(self):
        urls = [
            "https://x.com/alice/status/1234567890",
            "https://x.com/alice/status/1234567891",
            "https://www.reddit.com/r/a/comments/abc123/title/",
            "https://www.reddit.com/r/a/comments/abc124/title/",
            "https://www.reddit.com/r/a/comments/abc123/title/def456/",
            "https://www.reddit.com/r/a/comments/abc123/title/def457/",
            "https://www.reddit.com/r/a/comments/abc123//def458/",
            "https://www.reddit.com/r/a/comments/abc123/comment/def459/",
        ]
        self.assertEqual(len({od_post_key(u) for u in urls}), len(urls))

    def test_same_tweet_in_every_url_style(self):
        urls = [
            "https://x.com/alice/status/1234567890",
            "http://www.twitter.com/bob/statuses/1234567890/",
            "https://x.com:443/alice/status/1234567890",
            "https://user@x.com./alice/status/1234567890",
            "https://x.com/alice/status/123456789%30",
            "https://x.com/alice/status/01234567890",
            "x.com/alice/status/1234567890",
        ]
        self.assertEqual({od_post_key(u) for u in urls}, {"x:1234567890"})

    def test_same_comment_in_every_permalink_style(self):
        urls = [
            "https://www.reddit.com/r/a/comments/abc123/title/def456/",
            "https://old.reddit.com/r/b/comments/abc123/other/def456?context=3",
            "https://www.reddit.com/r/a/comments/abc123//def456/",
            "https://www.reddit.com/r/a/comments/abc123/comment/def456/",
            "https://www.reddit.com/comments/abc123/title/def456",
        ]
        self.assertEqual({od_post_key(u) for u in urls}, {"reddit:abc123:def456"})

    def test_url_without_a_post_id_keys_on_itself(self):
        for url in ("", "not a url", "https://x.com/alice", "https://netflix.com/a/status/1"):
            self.assertEqual(od_post_key(url), url)


if __name__ == "__main__":
    unittest.main()
