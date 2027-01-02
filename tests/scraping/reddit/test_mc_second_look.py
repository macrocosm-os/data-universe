"""RedditMCScraper: every unanswered post gets a second look; they share one wait."""
import datetime as dt
import unittest
from unittest.mock import AsyncMock, patch

from scraping.reddit import reddit_mc_scraper as mod
from scraping.reddit.model import RedditContent, RedditDataType
from scraping.reddit.reddit_mc_scraper import RedditMCScraper

DOWN = {"error": "archive_unavailable"}


def _content(i):
    created = dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=1)
    created = created.replace(second=0, microsecond=0)
    return RedditContent(
        id=f"t3_abc{i}", url=f"https://www.reddit.com/r/test/comments/abc{i}/x/",
        username="u1", communityName="r/test", body="body text here",
        createdAt=created, dataType=RedditDataType.POST, title="t", parentId=None,
        score=1, num_comments=0, scrapedAt=created,
    )


def _item(c):
    return {
        "id": c.id, "url": c.url, "username": c.username,
        "communityName": c.community, "body": c.body,
        "createdAt": c.created_at.isoformat(), "dataType": "post",
        "title": c.title, "parentId": None, "score": 1, "num_comments": 0,
        "media": None, "isNsfw": False,
    }


class SecondLookTests(unittest.IsolatedAsyncioTestCase):
    async def _run(self, plan):
        """plan: per post, its answers in order. 'ok' = the matching record."""
        contents = [_content(i) for i in range(len(plan))]
        left = {c.url: [_item(c) if a == "ok" else a for a in p]
                for c, p in zip(contents, plan)}
        calls = []

        async def lookup(url):
            calls.append(url)
            answer = left[url].pop(0)
            if isinstance(answer, Exception):
                raise answer
            return answer

        scraper = RedditMCScraper(apify_api_token="x")
        scraper._lookup = lookup
        with patch.object(mod.asyncio, "sleep", AsyncMock()) as sleep:
            res = await scraper.validate(
                [RedditContent.to_data_entity(c) for c in contents])
        self.assertTrue(all(not v for v in left.values()), "a planned look is missing")
        return res, len(calls), sleep.await_count

    async def test_outage_waits_once_and_looks_twice_at_every_post(self):
        res, calls, waits = await self._run([[DOWN, DOWN]] * 9)
        self.assertEqual((calls, waits), (18, 1))
        self.assertTrue(all(r.reason.startswith("UNFETCHABLE") for r in res))

    async def test_results_keep_the_order_of_the_entities(self):
        res, calls, waits = await self._run(
            [[DOWN, "ok"], ["ok"], [None, None], [DOWN, DOWN], [None, "ok"]])
        self.assertEqual([r.is_valid for r in res], [True, True, False, False, True])
        self.assertEqual(res[2].reason, "URL not found or inaccessible.")
        self.assertTrue(res[3].reason.startswith("UNFETCHABLE"))
        self.assertEqual((calls, waits), (9, 1))

    async def test_missing_post_hidden_by_a_hiccup_still_fails(self):
        res, _, _ = await self._run([[DOWN, None]])
        self.assertEqual(res[0].reason, "URL not found or inaccessible.")

    async def test_no_wait_when_every_post_is_answered(self):
        res, calls, waits = await self._run([["ok"]] * 3)
        self.assertTrue(all(r.is_valid for r in res))
        self.assertEqual((calls, waits), (3, 0))

    async def test_lookup_error_only_affects_its_own_post(self):
        res, _, _ = await self._run(
            [[RuntimeError("boom")], ["ok"], [DOWN, RuntimeError("later")], [DOWN, "ok"]])
        self.assertEqual([r.is_valid for r in res], [False, True, False, True])
        self.assertEqual(res[0].reason, "Validation error: boom")
        self.assertEqual(res[2].reason, "Validation error: later")


if __name__ == "__main__":
    unittest.main()
