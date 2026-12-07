"""Fresh-post validation against an archive snapshot.

The validator re-fetches Reddit through an archive that captures a post at
creation (score 0/1, no comments, pre-edit body) and re-crawls it ~36 h later.
A miner's honest later copy must not fail against that snapshot, while
fabricated content still must.
"""
import datetime as dt
import unittest

from common.data import DataEntity, DataLabel, DataSource
from scraping.reddit import utils
from scraping.reddit.model import RedditContent, RedditDataType


def _post(body="hello world, this is the body of the post", score=None, num_comments=None, age=dt.timedelta(hours=2)):
    created = dt.datetime.now(dt.timezone.utc) - age
    return RedditContent(
        id="t3_abc123", url="https://www.reddit.com/r/test/comments/abc123/x/",
        username="u1", communityName="r/test", body=body,
        createdAt=created.replace(second=0, microsecond=0), dataType=RedditDataType.POST,
        title="t", parentId=None, score=score, num_comments=num_comments,
        scrapedAt=(created + dt.timedelta(minutes=1)).replace(second=0, microsecond=0),
    )


def _entity(content: RedditContent) -> DataEntity:
    return RedditContent.to_data_entity(content)


class SnapshotAwareScoreAndComments(unittest.TestCase):
    def test_live_engagement_passes_against_creation_snapshot(self):
        submitted = _post(score=70, num_comments=12, age=dt.timedelta(hours=2))
        archive = _post(score=1, num_comments=0, age=dt.timedelta(hours=2))
        self.assertTrue(utils.validate_score_content(submitted, archive, _entity(submitted)).is_valid)
        self.assertTrue(utils.validate_comment_count(submitted, archive, _entity(submitted)).is_valid)

    def test_outlier_still_fails_when_archive_has_engagement(self):
        submitted = _post(score=5000, num_comments=900, age=dt.timedelta(hours=2))
        archive = _post(score=20, num_comments=3, age=dt.timedelta(hours=2))
        self.assertFalse(utils.validate_score_content(submitted, archive, _entity(submitted)).is_valid)
        self.assertFalse(utils.validate_comment_count(submitted, archive, _entity(submitted)).is_valid)

    def test_old_post_with_dead_archive_copy_is_not_exempt(self):
        # After the archive's second crawl a 1/0 copy means the post really is dead.
        submitted = _post(score=5000, num_comments=900, age=dt.timedelta(days=5))
        archive = _post(score=1, num_comments=0, age=dt.timedelta(days=5))
        self.assertFalse(utils.validate_score_content(submitted, archive, _entity(submitted)).is_valid)
        self.assertFalse(utils.validate_comment_count(submitted, archive, _entity(submitted)).is_valid)


class EditTolerantBody(unittest.TestCase):
    def test_exact_body_passes(self):
        c = _post(); self.assertTrue(utils.validate_reddit_content(c, _entity(c)).is_valid)

    def test_edited_continuation_passes(self):
        archive = _post(body="I've been making games with the two. Claude is very good at the animation side of things.")
        served = _post(body="I've been making games with the two. Claude is very good at the animation side of things. Edit: typo.")
        self.assertTrue(utils.validate_reddit_content(archive, _entity(served)).is_valid)

    def test_small_in_place_edit_passes(self):
        archive = _post(body="The quick brown fox jumps over the lazy dog and keeps running through the field.")
        served = _post(body="The quick brown fox jumped over the lazy dog and keeps running through the field.")
        self.assertTrue(utils.validate_reddit_content(archive, _entity(served)).is_valid)

    def test_different_body_fails(self):
        archive = _post(body="The quick brown fox jumps over the lazy dog and keeps running through the field.")
        served = _post(body="Buy cheap followers now, best prices, DM for details and bulk discounts today.")
        r = utils.validate_reddit_content(archive, _entity(served))
        self.assertFalse(r.is_valid); self.assertEqual(r.reason, "Reddit bodies do not match")


def _comment(body, score=None, age=dt.timedelta(days=5)):
    created = dt.datetime.now(dt.timezone.utc) - age
    return RedditContent(
        id="t1_def456", url="https://www.reddit.com/r/test/comments/abc123/x/def456/",
        username="u2", communityName="r/test", body=body,
        createdAt=created.replace(second=0, microsecond=0), dataType=RedditDataType.COMMENT,
        title=None, parentId="t3_abc123", score=score, num_comments=None,
        scrapedAt=(created + dt.timedelta(minutes=1)).replace(second=0, microsecond=0),
    )


class SizeReferenceIsTheArchive(unittest.TestCase):
    """A body that passes as an edit must not let the miner claim bytes the archive cannot verify."""
    BASE = "I have a question about arguments causing errors when I use a timeout in my scene."
    OLD = dt.timedelta(days=5)
    FRESH = dt.timedelta(hours=2)

    def _check(self, archive, body):
        # The served copy differs from the archive only in its body (no clock drift between the two).
        served = archive.copy(update={"body": body})
        return utils.validate_reddit_content(archive, _entity(served))

    def test_padded_body_fails(self):
        # Old, fresh-engaged, old-dead and fresh-snapshot posts alike.
        for age, score, nc in ((self.OLD, 40, 7), (self.FRESH, 40, 7), (self.OLD, 1, 0), (self.FRESH, None, None)):
            r = self._check(_post(body=self.BASE, score=score, num_comments=nc, age=age), self.BASE + " " + "x" * 130_000)
            self.assertFalse(r.is_valid, (age, score))
            self.assertEqual(r.reason, "The claimed bytes are too big compared to the actual Reddit content")

    def test_repeated_body_fails(self):
        # The reported pattern: ~20x the size of the real record, still starting with the real body.
        self.assertFalse(self._check(_post(body=self.BASE, score=40, num_comments=7, age=self.OLD), self.BASE * 20).is_valid)

    def test_padded_comment_fails(self):
        self.assertFalse(self._check(_comment("lol same", score=1, age=self.FRESH), "lol same" + "x" * 5_000).is_valid)

    def test_late_edit_within_cap_passes_at_any_age(self):
        edit = " Edit: solved it, the timer was freed before the callback. Thanks all!"
        for age in (self.OLD, self.FRESH):
            self.assertTrue(self._check(_post(body=self.BASE, score=40, num_comments=7, age=age), self.BASE + edit).is_valid, age)

    def test_growth_at_cap_boundary(self):
        archive = _post(body=self.BASE, score=40, num_comments=7, age=self.OLD)
        cap = utils.MAX_UNVERIFIED_EDIT_GROWTH_BYTES
        within = self.BASE + "y" * (cap + 10)   # cap + the existing 10-byte tolerance
        self.assertEqual(_entity(archive.copy(update={"body": within})).content_size_bytes
                         - _entity(archive).content_size_bytes, cap + 10)
        self.assertTrue(self._check(archive, within).is_valid)
        self.assertFalse(self._check(archive, within + "y").is_valid)

    def test_unchanged_body_passes(self):
        self.assertTrue(self._check(_post(body=self.BASE, score=40, num_comments=7, age=self.OLD), self.BASE).is_valid)

    def test_truncated_body_cannot_claim_archive_size(self):
        # A shorter served body is sized by what it contains, not by the archive copy.
        archive = _post(body=self.BASE * 10, score=40, num_comments=7, age=self.OLD)
        served = archive.copy(update={"body": self.BASE[:20]})
        claim = _entity(served)
        claim = DataEntity(uri=claim.uri, datetime=claim.datetime, source=claim.source, label=claim.label,
                           content=claim.content, content_size_bytes=_entity(archive).content_size_bytes)
        r = utils.validate_reddit_content(archive, claim)
        self.assertFalse(r.is_valid)
        self.assertEqual(r.reason, "The claimed bytes are too big compared to the actual Reddit content")

class BodyComparisonIsBounded(unittest.TestCase):
    """difflib is quadratic; a long scrambled body must be rejected without running it on the whole text."""
    LONG = ("The timer node was freed before the callback ran, so the signal fired into nothing. " * 120)

    def test_long_scrambled_body_rejected_fast(self):
        import time
        start = time.monotonic()
        self.assertFalse(utils._bodies_equivalent(self.LONG[::-1], self.LONG))
        self.assertLess(time.monotonic() - start, 1.0)

    def test_small_edit_inside_long_body_passes(self):
        edited = self.LONG[:5000] + "the callback was queued twice" + self.LONG[5000:]
        self.assertTrue(utils._bodies_equivalent(edited, self.LONG))

    def test_small_typo_fix_passes(self):
        self.assertTrue(utils._bodies_equivalent("I have a qeustion about timers.", "I have a question about timers."))

    def test_unrelated_short_body_fails(self):
        self.assertFalse(utils._bodies_equivalent("Completely different words here.", "I have a question about timers."))


if __name__ == "__main__":
    unittest.main()
