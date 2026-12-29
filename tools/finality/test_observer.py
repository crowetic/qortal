import json
import unittest
from unittest.mock import patch

from observer import CONFIG, get_local, observe


A, B, C = ("Q" + c * 33 for c in "abc")


def row(name, level, timestamp=100):
    return dict(minterAddress=name, minterLevel=level, timestamp=timestamp)


def account(name, level, minted):
    return dict(address=name, level=level, blocksMinted=minted, blocksMintedPenalty=0,
                blocksMintedAdjustment=80, flags=0)


class ObserverTests(unittest.TestCase):
    def setUp(self):
        self.config = json.loads(CONFIG.read_text())
        self.heights = [2849828, 2849829, 2849831]
        self.windows = [[row(A, 2), row(A, 2), row(B, 1), row(C, 0)],
                        [row(A, 9, 200), row(C, 5, 200)]]
        self.details = {A: account(A, 2, 16), B: account(B, 1, 9)}
        self.calls = []

    def get(self, path):
        self.calls.append(path)
        if path == "/blocks/height":
            return self.heights.pop(0)
        if path == "/addresses/online":
            return self.windows.pop(0)
        return self.details[path.removeprefix("/addresses/")]

    def sample(self, gap=0):
        return observe(self.get, self.config, gap, sleep=lambda _: None)

    def test_distinct_minters_and_no_identity_output(self):
        result = self.sample()
        self.assertEqual(4, result["first"]["rows"])
        self.assertEqual(3, result["first"]["minters"])
        self.assertEqual(2, result["positive_level_minters"])
        self.assertEqual(1, self.calls.count("/addresses/" + A))
        self.assertNotIn("/addresses/" + C, self.calls)
        self.assertNotIn(A, json.dumps(result))
        self.assertNotIn("second", result)
        self.assertEqual(25, result["policies"]["minted"]["weight"])
        self.assertEqual(7, result["policies"]["sqrt"]["weight"])

    def test_later_levels_never_change_denominator(self):
        result = self.sample(1)
        self.assertEqual(1, result["retained_minters"])
        level = result["policies"]["level"]
        self.assertEqual((3, 3, 2), (level["weight"], level["quorum"], level["retained_weight"]))
        self.assertFalse(level["retained_meets_threshold"])
        self.assertEqual(1, level["largest_first_absences_to_miss_quorum"])

    def test_founder_and_penalty(self):
        self.details[B].update(flags=1, blocksMintedPenalty=-1)
        self.details[A].update(flags=1)
        self.windows[0] = [row(A, 10), row(B, 1)]
        result = self.sample()["policies"]
        self.assertEqual(11, result["level"]["weight"])
        self.assertEqual(6, result["capped"]["weight"])
        self.assertEqual(24, result["minted"]["weight"])

    def test_adjustment_threshold(self):
        self.heights = [2206300, 2206300]
        self.assertEqual(185, self.sample()["policies"]["minted"]["weight"])

    def test_boundary_and_reversal(self):
        for pair in ([100, 101], [2206300, 2206301], [2849999, 2850000], [2849828, 2849827]):
            self.windows = [[row(A, 2)]]
            self.heights = list(pair)
            with self.assertRaises(ValueError):
                self.sample()

    def test_zero_minted_cohort_preserves_other_policies(self):
        for data in self.details.values():
            data["blocksMinted"] = 0
        result = self.sample()["policies"]
        self.assertEqual(3, result["level"]["weight"])
        for policy in ("minted", "sqrt"):
            self.assertIn("unavailable", result[policy])
            self.assertNotIn("quorum", result[policy])

    def test_unusable_windows(self):
        for rows in ([], [row(C, 0)], [row(A, 2), row(A, 1)], [row(A, 2), row(B, 1, 200)],
                     [row("../invalid", 1)], [row(A, 3)]):
            self.windows = [rows]
            self.heights = [2849828, 2849828]
            with self.assertRaises(ValueError):
                self.sample()

    def test_repeated_timestamp_rejected(self):
        self.windows[1] = self.windows[0]
        with self.assertRaises(ValueError):
            self.sample(1)

    def test_mismatched_identity_or_negative_count(self):
        self.details[A]["address"] = B
        with self.assertRaises(ValueError):
            self.sample()
        self.details[A] = account(A, 9, -1)
        self.windows = [[row(A, 9)]]
        self.heights = [2849828, 2849829]
        with self.assertRaises(ValueError):
            self.sample()

    @patch("observer.HTTPConnection")
    def test_no_redirect_followed(self, connection):
        client = connection.return_value
        client.getresponse.return_value.status = 302
        with self.assertRaises(ValueError):
            get_local(12391, "/blocks/height")
        connection.assert_called_once_with("127.0.0.1", 12391, timeout=15)
        client.request.assert_called_once_with("GET", "/blocks/height", headers={"Accept": "application/json"})
        client.close.assert_called_once()
