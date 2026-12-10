import unittest

from src.pipeline.backoff import full_jitter, upper_bound


class Backoff(unittest.TestCase):
    def test_upper_bounds_match_report_table(self):
        self.assertEqual([upper_bound(n) for n in range(3)], [1, 2, 4])

    def test_cap_applies_when_n_large(self):
        self.assertEqual(upper_bound(10), 30)

    def test_jitter_range(self):
        for n, hi in enumerate((1, 2, 4)):
            self.assertEqual(full_jitter(n, rng=lambda: 0.0), 0.0)
            self.assertEqual(full_jitter(n, rng=lambda: 1.0), hi)
            for _ in range(200):
                self.assertTrue(0 <= full_jitter(n) <= hi)


if __name__ == "__main__":
    unittest.main()
