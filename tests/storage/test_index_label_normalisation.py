"""Validator-side label normalisation must match DataLabel.

Miners store labels with DataLabel, which applies str.lower(). If the validator
casefolds instead, labels such as "#fußball" ("#fussball" under casefold) or
"#ελλάς" ("#ελλάσ") are requested under a label the miner never stored, and the
honest miner fails P2P validation.
"""

import datetime as dt
import os
import tempfile
import unittest

from common.data import DataSource
from scraping.x.model import XContent
from storage.miner.sqlite_miner_storage import SqliteMinerStorage
from storage.validator.sqlite_memory_validator_storage import (
    SqliteMemoryValidatorStorage,
)
from vali_utils import utils as vali_utils


def _tweet(hashtag: str, n: int) -> XContent:
    ts = dt.datetime.now(dt.timezone.utc).replace(
        minute=5, second=0, microsecond=0
    ) - dt.timedelta(hours=2)
    return XContent(
        username="@honest",
        text=f"Spieltag {n} {hashtag}",
        url=f"https://x.com/honest/status/{1790000000000000000 + n}",
        timestamp=ts,
        tweet_hashtags=[hashtag],
        scraped_at=ts + dt.timedelta(minutes=10),
    )


class TestIndexLabelNormalisation(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.miner = SqliteMinerStorage(
            database=os.path.join(self.tmp.name, "m.sqlite"),
            max_database_size_gb_hint=1,
        )
        self.validator = SqliteMemoryValidatorStorage()
        # The in-memory database is shared while any connection to it is open.
        self.addCleanup(self.validator.continuous_connection_do_not_reuse.close)

    def _index_roundtrip(self, hashtags: list[str], hotkey: str):
        self.miner.store_data_entities(
            [XContent.to_data_entity(_tweet(tag, i)) for i, tag in enumerate(hashtags)]
        )
        self.miner.refresh_compressed_index(dt.timedelta(minutes=0))
        self.validator.upsert_compressed_miner_index(
            self.miner.get_compressed_index(), hotkey, credibility=1.0
        )
        return self.validator.read_miner_index(hotkey)

    def _assert_bucket_served(self, hashtag: str):
        index = self._index_roundtrip([hashtag] * 3, f"honest-{hashtag}")
        bucket = vali_utils.choose_data_entity_bucket_to_query(index)
        self.assertEqual(bucket.id.label.value, hashtag.lower())

        served = self.miner.list_data_entities_in_data_entity_bucket(bucket.id)
        self.assertEqual(
            (len(served), vali_utils.are_entities_valid(served, bucket)), (3, (True, ""))
        )

    def test_ascii_label(self):
        self._assert_bucket_served("#Bitcoin")

    def test_sharp_s_label(self):
        self._assert_bucket_served("#Fußball")

    def test_greek_final_sigma_label(self):
        self._assert_bucket_served("#Ελλάς")

    def test_whole_index_readable_with_label_at_length_limit(self):
        long_tag = "#" + "a" * 138 + "ß"
        index = self._index_roundtrip([long_tag, "#bitcoin"], "honest-long")
        self.assertEqual(
            sorted(b.label for b in index.scorable_data_entity_buckets),
            sorted(["#bitcoin", long_tag]),
        )


if __name__ == "__main__":
    unittest.main()
