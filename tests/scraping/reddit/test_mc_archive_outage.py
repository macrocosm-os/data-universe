import datetime as dt
import unittest
from unittest.mock import AsyncMock, patch

from scraping.reddit import reddit_mc_scraper as mod
from scraping.reddit.model import RedditContent, RedditDataType
from scraping.reddit.reddit_mc_scraper import RedditMCScraper

DOWN = {"error": "archive_unavailable"}


def entity(i):
    t = dt.datetime(2026, 11, 1, 10, 0, tzinfo=dt.timezone.utc)
    return RedditContent.to_data_entity(RedditContent(
        id=f"t3_abc{i}", url=f"https://www.reddit.com/r/test/comments/abc{i}/title/",
        username="someone", communityName="r/test", body="body", createdAt=t,
        dataType=RedditDataType.POST, title="title", scrapedAt=t, media=None,
        is_nsfw=False, score=1, upvote_ratio=1.0, num_comments=0,
        parentId=None))


class ArchiveOutageTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        RedditMCScraper._note_recheck(helped=True)
        self.s = RedditMCScraper(apify_api_token="x")

    async def run_with(self, answers):
        self.s._lookup = AsyncMock(side_effect=answers)
        with patch.object(mod.asyncio, "sleep", AsyncMock()) as sleep:
            out = await self.s.validate([entity(i) for i in range(self.n)])
        return out, self.s._lookup.await_count, sleep.await_count

    async def test_outage_skips_recheck_but_stays_neutral(self):
        self.n = 10
        out, lookups, waits = await self.run_with([DOWN] * 20)
        self.assertEqual((lookups, waits), (3 * 2 + 7, 3))
        self.assertTrue(all(r.reason.startswith("UNFETCHABLE") for r in out))

    async def test_answers_for_other_posts_do_not_end_the_skip(self):
        self.n = 6
        # 3 useless re-checks, an empty answer (always re-checked), 2 more down
        out, lookups, waits = await self.run_with([DOWN] * 6 + [None, None] + [DOWN] * 2)
        self.assertEqual((lookups, waits), (10, 4))
        self.assertFalse(out[3].reason.startswith("UNFETCHABLE"))

    async def test_helpful_recheck_resets_the_count(self):
        self.n = 4
        # down twice, then a re-check that gets an answer, then down again
        _, lookups, waits = await self.run_with([DOWN] * 4 + [DOWN, None] + [DOWN] * 2)
        self.assertEqual((lookups, waits), (8, 4))
        self.assertFalse(RedditMCScraper._in_outage())

    async def test_recheck_resumes_after_the_skip_expires(self):
        RedditMCScraper._useless_rechecks = 3
        RedditMCScraper._skip_recheck_until = mod.time.monotonic() - 1
        self.n = 2
        _, lookups, waits = await self.run_with([DOWN, DOWN, DOWN])
        self.assertEqual((lookups, waits), (3, 1))

    async def test_empty_answer_is_always_rechecked_during_outage(self):
        RedditMCScraper._useless_rechecks = 3
        RedditMCScraper._skip_recheck_until = mod.time.monotonic() + 600
        self.n = 1
        _, lookups, waits = await self.run_with([None, None])
        self.assertEqual((lookups, waits), (2, 1))

    async def test_single_blip_is_still_rechecked(self):
        self.n = 1
        _, lookups, waits = await self.run_with([DOWN, DOWN])
        self.assertEqual((lookups, waits), (2, 1))


if __name__ == "__main__":
    unittest.main()
