"""The uploader's label SQL must select cashtag ($AAPL) rows in every stored form: '#AAPL' (reference scraper),
'AAPL' and '$AAPL'; hashtag jobs keep their existing behaviour."""
import json
import sqlite3
import unittest

from common.data import DataSource
from upload_utils.s3_uploader import S3PartitionedUploader


def _selects(label, hashtags, row_label=None):
    con = sqlite3.connect(":memory:")
    con.execute("CREATE TABLE t (label TEXT, content TEXT)")
    con.execute("INSERT INTO t VALUES (?, ?)", (row_label, json.dumps({"tweet_hashtags": hashtags})))
    where = S3PartitionedUploader._build_label_conditions(DataSource.X.value, label)
    return con.execute(f"SELECT COUNT(*) FROM t WHERE {where}").fetchone()[0] == 1


class TestUploaderCashtagLabel(unittest.TestCase):
    def test_cashtag_job_selects_reference_format(self):
        self.assertTrue(_selects("$AAPL", ["#AAPL", "#stocks"]))

    def test_cashtag_job_selects_dollar_format(self):
        self.assertTrue(_selects("$AAPL", ["$AAPL"]))

    def test_cashtag_job_rejects_other_tags(self):
        self.assertFalse(_selects("$AAPL", ["#MSFT"]))

    def test_hashtag_jobs_unchanged(self):
        self.assertTrue(_selects("#Ukraine", ["#ukraine"]))
        self.assertTrue(_selects("ukraine", ["#ukraine"]))
        self.assertTrue(_selects("#Ukraine", [], row_label="#ukraine"))
        self.assertFalse(_selects("#Ukraine", ["#russia"]))


if __name__ == "__main__":
    unittest.main()
