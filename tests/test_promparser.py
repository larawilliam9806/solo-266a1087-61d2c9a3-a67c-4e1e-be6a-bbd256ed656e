"""Prometheus 文本解析器测试。"""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from web.promparser import MetricsParseError, parse_histogram  # noqa: E402

SAMPLE = """# HELP http_request_duration_seconds HTTP request latency in seconds
# TYPE http_request_duration_seconds histogram
http_request_duration_seconds_bucket{instance="a",le="0.05"} 12
http_request_duration_seconds_bucket{instance="a",le="0.1"} 20
http_request_duration_seconds_bucket{instance="a",le="0.25"} 27
http_request_duration_seconds_bucket{instance="a",le="+Inf"} 30
http_request_duration_seconds_sum{instance="a"} 4.2
http_request_duration_seconds_count{instance="a"} 30
# TYPE other_metric counter
other_metric_total 5
"""

UNSORTED = """# TYPE m histogram
m_bucket{le="0.5"} 3
m_bucket{le="0.1"} 2
m_bucket{le="+Inf"} 4
m_count 4
"""


class ParseHistogramTest(unittest.TestCase):
    def test_parse_basic(self):
        s = parse_histogram(SAMPLE, "http_request_duration_seconds")
        self.assertEqual(s.upper_bounds, (0.05, 0.1, 0.25))
        self.assertEqual(s.cumulative, (12, 20, 27, 30))
        self.assertEqual(s.sample_count, 30)

    def test_unsorted_buckets_get_sorted(self):
        s = parse_histogram(UNSORTED, "m")
        self.assertEqual(s.upper_bounds, (0.1, 0.5))
        self.assertEqual(s.cumulative, (2, 3, 4))

    def test_missing_type_raises(self):
        with self.assertRaises(MetricsParseError):
            parse_histogram("foo 1\n", "m")

    def test_missing_inf_raises(self):
        with self.assertRaises(MetricsParseError):
            parse_histogram(
                '# TYPE m histogram\nm_bucket{le="0.1"} 2\nm_count 2\n', "m"
            )

    def test_zero_observation_labeled_histogram(self):
        # prometheus_client 对带标签且零观测的 Histogram 只输出 HELP/TYPE
        text = (
            "# HELP m latency\n# TYPE m histogram\n"
            "# TYPE other counter\nother_total 1\n"
        )
        s = parse_histogram(text, "m")
        self.assertEqual(s.upper_bounds, ())
        self.assertEqual(s.cumulative, (0,))
        self.assertEqual(s.sample_count, 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
