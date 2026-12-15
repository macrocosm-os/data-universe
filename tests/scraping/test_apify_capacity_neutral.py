"""Apify's concurrent-run limit is no-verdict (UNFETCHABLE), not a miner failure."""
import asyncio
import datetime as dt
import unittest
from unittest.mock import AsyncMock, MagicMock

import httpx
from apify_client._errors import ApifyApiError

from common.data import DataEntity, DataLabel, DataSource
from scraping.apify import ActorRunError, is_concurrency_limit_error
from scraping.reddit.model import RedditContent, RedditDataType
from scraping.reddit.reddit_mc_scraper import RedditMCScraper
from scraping.x.apidojo_scraper import ApiDojoTwitterScraper

LIMIT_MESSAGE = (
    "By launching this job you will exceed your limit of 128 concurrent Actor runs. "
    "Please consider upgrading or purchasing an increase to concurrent Actor runs as an add-on."
)


def _api_error(message, status_code=402):
    response = httpx.Response(
        status_code,
        json={"error": {"type": "some-type", "message": message}},
        request=httpx.Request("POST", "https://api.apify.com/v2/acts/x/runs"),
    )
    return ApifyApiError(response, attempt=1)


LIMIT = _api_error(LIMIT_MESSAGE)


class ConcurrencyLimitTests(unittest.TestCase):
    def test_only_the_apify_api_limit_error_matches(self):
        self.assertTrue(is_concurrency_limit_error(LIMIT))
        # Same words from somewhere else, e.g. a run dump echoing a miner's URI.
        self.assertFalse(is_concurrency_limit_error(ActorRunError(LIMIT_MESSAGE)))
        self.assertFalse(is_concurrency_limit_error(_api_error("Invalid concurrent Actor runs value")))

    def test_x_limit_is_unfetchable_and_other_errors_still_fail(self):
        now = dt.datetime.now(dt.timezone.utc).replace(second=0, microsecond=0)
        entity = DataEntity(uri="https://x.com/user/status/1234567890", datetime=now,
                            source=DataSource.X, label=DataLabel(value="#a"),
                            content=b"{}", content_size_bytes=2)
        for exc, neutral in ((LIMIT, True), (ActorRunError("boom"), False)):
            runner = MagicMock(); runner.run = AsyncMock(side_effect=exc)
            r = asyncio.run(ApiDojoTwitterScraper(runner=runner).validate([entity]))[0]
            self.assertEqual(r.reason.startswith("UNFETCHABLE"), neutral, r.reason)

    def test_reddit_limit_is_unfetchable_and_other_errors_still_fail(self):
        created = dt.datetime.now(dt.timezone.utc).replace(second=0, microsecond=0)
        c = RedditContent(id="t3_abc123", url="https://www.reddit.com/r/test/comments/abc123/x/",
                          username="u1", communityName="r/test", body="body", createdAt=created,
                          dataType=RedditDataType.POST, title="t", parentId=None, score=1,
                          num_comments=0, scrapedAt=created)
        for exc, neutral in ((LIMIT, True), (RuntimeError("boom"), False)):
            s = RedditMCScraper(apify_api_token="x")
            s._lookup = AsyncMock(side_effect=exc)
            r = asyncio.run(s.validate([RedditContent.to_data_entity(c)]))[0]
            self.assertEqual(r.reason.startswith("UNFETCHABLE"), neutral, r.reason)


if __name__ == "__main__":
    unittest.main()
