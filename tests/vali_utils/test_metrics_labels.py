"""Every `metrics.X.labels(...)` call must use the label names X was declared with.

prometheus_client raises ValueError("Incorrect label names") on a mismatch. In
Validator.set_weights() that exception left the main loop iteration after the
weights were set, so save_state() and get_updated_lookup() never ran.
"""
import ast
import unittest
from pathlib import Path

import vali_utils.metrics as metrics

REPO = Path(__file__).resolve().parents[2]
PACKAGES = ("common", "neurons", "rewards", "scraping", "vali_utils")


def label_calls():
    for package in PACKAGES:
        for path in sorted((REPO / package).rglob("*.py")):
            for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
                if (
                    isinstance(node, ast.Call)
                    and isinstance(node.func, ast.Attribute)
                    and node.func.attr == "labels"
                    and isinstance(node.func.value, ast.Attribute)
                    and isinstance(node.func.value.value, ast.Name)
                    and node.func.value.value.id == "metrics"
                ):
                    where = f"{path.relative_to(REPO)}:{node.lineno}"
                    yield where, node.func.value.attr, [k.arg for k in node.keywords]


class TestMetricsLabels(unittest.TestCase):
    def test_every_labels_call_matches_the_declaration(self):
        calls = list(label_calls())
        self.assertTrue(calls, "no metrics.X.labels(...) call found")
        for where, name, labels in calls:
            with self.subTest(where=where, metric=name):
                # .labels() itself raises ValueError on a mismatch.
                getattr(metrics, name).labels(**{label: "test" for label in labels})

    def test_set_weights_duration_can_be_observed_per_status(self):
        for status in ("ok", "fail"):
            metrics.SET_WEIGHTS_SUBTENSOR_DURATION.labels(
                hotkey="test", status=status
            ).observe(1.0)


if __name__ == "__main__":
    unittest.main()
