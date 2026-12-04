"""Cashtag DD labels ($AAPL) must match rows whose tweet_hashtags hold the reference '#AAPL' format.

ApiDojoTwitterScraper._extract_tags formats entities.hashtags AND entities.symbols as "#" + text,
so a cashtag never appears with a leading '$' in tweet_hashtags.
"""
import unittest

from vali_utils.s3_utils import DuckDBSampledValidator


def _match(label, hashtags):
    v = DuckDBSampledValidator.__new__(DuckDBSampledValidator)
    row = {"tweet_hashtags": hashtags}
    return v._check_row_matches_job(row, "x", label, None, None, None, True, False, False)


class TestCashtagLabelMatch(unittest.TestCase):
    def test_cashtag_job_matches_reference_format(self):
        self.assertTrue(_match("$AAPL", ["#AAPL", "#stocks"]))

    def test_cashtag_job_still_matches_dollar_format(self):
        # scrapers that keep the '$' must keep passing
        self.assertTrue(_match("$AAPL", ["$AAPL"]))

    def test_cashtag_job_rejects_other_tags(self):
        self.assertFalse(_match("$AAPL", ["#MSFT"]))

    def test_hashtag_jobs_unchanged(self):
        self.assertTrue(_match("#Ukraine", ["#ukraine"]))
        self.assertTrue(_match("ukraine", ["#ukraine"]))
        self.assertFalse(_match("#Ukraine", ["#russia"]))


if __name__ == "__main__":
    unittest.main()
