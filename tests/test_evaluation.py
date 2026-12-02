"""判定引擎单元测试：重点验证跨桶上下界、重启/失败/零流量保护。"""

import sys
import os
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from web.evaluation import (  # noqa: E402
    GO,
    INCONCLUSIVE,
    PAUSE,
    HistogramSnapshot,
    InstanceState,
    RoundRecord,
    evaluate,
    pass_count_bounds,
)

BOUNDS = (0.05, 0.1, 0.25, 0.5, 1.0)


def snap(name, counts, total=None):
    # counts: 含 +Inf 的各累计桶值
    return HistogramSnapshot(
        metric_name=name,
        upper_bounds=BOUNDS,
        cumulative=tuple(counts),
        sample_count=total if total is not None else counts[-1],
    )


def delta_counts(*values):
    return values


def make_round(states, valid=True, reason=None):
    return RoundRecord(
        round_id=2,
        started_at="t0",
        finished_at="t1",
        instances=states,
        valid=valid,
        invalid_reason=reason,
    )


def paired_state(instance_id, base_counts, cur_counts, restarted=False,
                 ok=True, error=None, cur_bounds=BOUNDS):
    base = snap("m", base_counts)
    cur = HistogramSnapshot(
        metric_name="m",
        upper_bounds=cur_bounds,
        cumulative=tuple(cur_counts),
        sample_count=cur_counts[-1],
    )
    return InstanceState(
        instance_id=instance_id,
        ok=ok,
        snapshot=cur,
        error=error,
        restarted=restarted,
        baseline_round_id=1,
        baseline=None if restarted else base,
    )


class PassCountBoundsTest(unittest.TestCase):
    def test_threshold_below_all_buckets(self):
        # 窗口新增: 10 个请求；桶累计 [2, 5, 8, 10, 10, 10]
        d = (2, 5, 8, 10, 10, 10)
        definite, possible = pass_count_bounds(BOUNDS, d, 10, 0.01)
        self.assertEqual((definite, possible), (0, 2))  # 全不确定，最多 2 个达标

    def test_threshold_inside_gap_both_sides_uncertain(self):
        d = (2, 5, 8, 10, 10, 10)
        # T=0.2 落在 (0.1, 0.25) 之间：必然达标=5，可能达标=8
        definite, possible = pass_count_bounds(BOUNDS, d, 10, 0.2)
        self.assertEqual((definite, possible), (5, 8))

    def test_threshold_exactly_on_bucket_boundary_is_exact(self):
        d = (2, 5, 8, 10, 10, 10)
        # T=0.1 恰好是桶边界：bisect_right->j=1(5), bisect_left->k=1(5)
        definite, possible = pass_count_bounds(BOUNDS, d, 10, 0.1)
        self.assertEqual(definite, possible)
        self.assertEqual(definite, 5)

    def test_threshold_above_all_finite_buckets(self):
        d = (2, 5, 8, 10, 10, 10)
        definite, possible = pass_count_bounds(BOUNDS, d, 10, 5.0)
        self.assertEqual((definite, possible), (10, 10))  # +Inf 之内全部可能

    def test_all_requests_slow_lower_is_zero(self):
        # 没有任何请求落入 <=0.1 的桶；0.25 桶有 3 个新增
        d = (0, 0, 3, 8, 10, 10)
        definite, possible = pass_count_bounds(BOUNDS, d, 10, 0.2)
        self.assertEqual((definite, possible), (0, 3))


class EvaluateGoPauseTest(unittest.TestCase):
    def _two_instance_round(self, base_a, cur_a, base_b, cur_b):
        return make_round([
            paired_state("a", base_a, cur_a),
            paired_state("b", base_b, cur_b),
        ])

    def test_go_when_lower_bound_meets_target(self):
        # A: 新增 10 个，<=0.1 的有 8 个；B: 新增 10 个，<=0.1 的有 9 个
        r = self._two_instance_round(
            (0, 0, 0, 0, 0, 0), (0, 8, 8, 9, 10, 10),
            (0, 0, 0, 0, 0, 0), (0, 9, 9, 10, 10, 10),
        )
        v = evaluate(r, threshold_seconds=0.1, target_ratio=0.8)
        self.assertEqual(v.status, GO)
        self.assertEqual(v.total_new, 20)
        self.assertAlmostEqual(v.lower_ratio, 17 / 20)
        self.assertEqual(v.upper_ratio, v.lower_ratio)  # 门槛在桶边界上 -> 精确

    def test_pause_when_upper_bound_below_target(self):
        # 两个实例各新增 10 个，可能达标（<=0.25）的分别只有 6、7 个
        r = self._two_instance_round(
            (0, 0, 0, 0, 0, 0), (2, 4, 6, 8, 10, 10),
            (0, 0, 0, 0, 0, 0), (3, 5, 7, 9, 10, 10),
        )
        v = evaluate(r, threshold_seconds=0.2, target_ratio=0.9)
        self.assertEqual(v.status, PAUSE)
        # 上界 = (6+7)/20 = 0.65 < 0.9
        self.assertAlmostEqual(v.upper_ratio, 0.65)
        self.assertAlmostEqual(v.lower_ratio, (4 + 5) / 20)

    def test_inconclusive_when_target_inside_interval(self):
        # 必然达标 5/10，可能达标 8/10；目标 70% 落在 [50%, 80%]
        r = make_round([
            paired_state("a", (0, 0, 0, 0, 0, 0), (2, 5, 8, 10, 10, 10)),
        ])
        v = evaluate(r, threshold_seconds=0.2, target_ratio=0.7)
        self.assertEqual(v.status, INCONCLUSIVE)
        self.assertAlmostEqual(v.lower_ratio, 0.5)
        self.assertAlmostEqual(v.upper_ratio, 0.8)

    def test_upper_bound_equal_target_is_inconclusive_not_pause(self):
        # 可能达标恰为 8/10 = 目标 80%：上界不严格低于目标，不能判暂停
        r = make_round([
            paired_state("a", (0, 0, 0, 0, 0, 0), (2, 5, 8, 10, 10, 10)),
        ])
        v = evaluate(r, threshold_seconds=0.2, target_ratio=0.8)
        self.assertEqual(v.status, INCONCLUSIVE)
        self.assertAlmostEqual(v.upper_ratio, 0.8)
        # 目标高于上界（0.81 > 0.8）且高于下界 -> 暂停
        v2 = evaluate(r, threshold_seconds=0.2, target_ratio=0.81)
        self.assertEqual(v2.status, PAUSE)

    def test_lower_bound_equal_target_is_go(self):
        # 必然达标恰为 5/10 = 目标 50%：下界达到目标即可放量
        r = make_round([
            paired_state("a", (0, 0, 0, 0, 0, 0), (2, 5, 8, 10, 10, 10)),
        ])
        v = evaluate(r, threshold_seconds=0.1, target_ratio=0.5)
        self.assertEqual(v.status, GO)
        self.assertAlmostEqual(v.lower_ratio, 0.5)

    def test_aggregation_across_two_instances_sums_counts(self):
        r = self._two_instance_round(
            (0, 0, 0, 0, 0, 0), (2, 5, 8, 10, 10, 10),
            (0, 0, 0, 0, 0, 0), (0, 3, 6, 7, 9, 10),
        )
        v = evaluate(r, threshold_seconds=0.2, target_ratio=0.5)
        self.assertEqual(v.total_new, 20)
        self.assertEqual(v.definite_pass, 5 + 3)
        self.assertEqual(v.possible_pass, 8 + 6)
        # 下界 8/20=0.4 < 0.5，上界 14/20=0.7 >= 0.5 -> 证据不足
        self.assertEqual(v.status, INCONCLUSIVE)


class GuardrailTest(unittest.TestCase):
    def test_no_baseline_first_round_inconclusive(self):
        cur = snap("m", (2, 5, 8, 10, 10, 10))
        st = InstanceState("a", ok=True, snapshot=cur, baseline_round_id=None)
        r = make_round([st])
        v = evaluate(r, 0.2, 0.9)
        self.assertEqual(v.status, INCONCLUSIVE)
        self.assertIn("基线", v.reason)

    def test_restarted_instance_inconclusive(self):
        r = make_round([
            paired_state("a", (5, 5, 5, 5, 5, 5), (1, 1, 1, 1, 1, 1),
                         restarted=True),
        ])
        v = evaluate(r, 0.2, 0.9)
        self.assertEqual(v.status, INCONCLUSIVE)
        self.assertIn("重启", v.reason)

    def test_scrape_failure_invalid_round_inconclusive(self):
        r = make_round(
            [InstanceState("a", ok=False, error="抓取超时: ...")],
            valid=False,
            reason="a 抓取失败",
        )
        v = evaluate(r, 0.2, 0.9)
        self.assertEqual(v.status, INCONCLUSIVE)
        self.assertIsNone(v.lower_ratio)

    def test_zero_new_requests_inconclusive(self):
        r = make_round([
            paired_state("a", (2, 5, 8, 10, 10, 10), (2, 5, 8, 10, 10, 10)),
        ])
        v = evaluate(r, 0.2, 0.9)
        self.assertEqual(v.status, INCONCLUSIVE)
        self.assertIn("没有新增请求", v.reason)

    def test_different_bucket_layout_treated_as_restart(self):
        # 滚动发布：新实例换了一套桶边界，旧累计桶不可逐桶相减
        new_bounds = (0.02, 0.05, 0.1, 0.2, 0.4, 0.8)
        cur = HistogramSnapshot(
            "m", new_bounds, (1, 2, 3, 4, 5, 6, 6), sample_count=6
        )
        base = snap("m", (2, 5, 8, 10, 10, 10))
        st = InstanceState(
            "a", ok=True, snapshot=cur, restarted=True,
            baseline_round_id=1, baseline=base,
        )
        r = make_round([st])
        v = evaluate(r, 0.2, 0.9)
        self.assertEqual(v.status, INCONCLUSIVE)
        self.assertIn("重启", v.reason)

    def test_recompute_with_new_threshold_uses_stored_data_only(self):
        # 同一条 RoundRecord 连续换门槛，结果只取决于存储数据
        r = make_round([
            paired_state("a", (0, 0, 0, 0, 0, 0), (2, 5, 8, 10, 10, 10)),
        ])
        v_strict = evaluate(r, threshold_seconds=0.01, target_ratio=0.9)
        v_loose = evaluate(r, threshold_seconds=2.0, target_ratio=0.9)
        self.assertEqual(v_strict.status, PAUSE)      # 上界仅 2/10
        self.assertEqual(v_loose.status, GO)          # 全部 10 个都达标
        self.assertEqual(v_strict.total_new, v_loose.total_new)

    def test_invalid_arguments(self):
        r = make_round([
            paired_state("a", (0, 0, 0, 0, 0, 0), (1, 1, 1, 1, 1, 1)),
        ])
        with self.assertRaises(ValueError):
            evaluate(r, threshold_seconds=-1, target_ratio=0.5)
        with self.assertRaises(ValueError):
            evaluate(r, threshold_seconds=0.1, target_ratio=1.5)


if __name__ == "__main__":
    unittest.main(verbosity=2)
