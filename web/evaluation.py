"""放量核验判定引擎（纯函数，无 IO 依赖）。

核心思路
========
Prometheus Histogram 暴露的是**累计桶**：``C_i = 延迟 <= b_i 的请求数``，
最后一个 ``+Inf`` 桶等于 ``_count``。两次成功抓取之间，同一实例同一分桶
布局下，窗口内新增请求的累计桶可直接逐桶相减得到。

给定延迟门槛 T（秒），窗口内达标（延迟 <= T）请求数无法精确读出时，
用桶边界夹住：

* 令 ``j = bisect_right(bounds, T) - 1``，则 ``C_j`` 个请求必然达标
  （它们的延迟 <= b_j <= T），即**达标下界**；
* 令 ``k = bisect_left(bounds, T)``，则 ``C_k`` 个请求*可能*达标
  （边界 ``b_k >= T`` 的桶里可能混有 <= T 的请求），即**达标上界**；
* T 恰好落在桶边界上时 j+1 == k，上下界相等，结果是精确值。

全站把各实例的必然达标数、可能达标数、新增总数分别求和：

    lower_ratio = definite_pass / total_new
    upper_ratio = possible_pass / total_new

判定：
    lower_ratio >= target  -> go（可放量）
    upper_ratio <  target  -> pause（暂停）
    其余                    -> inconclusive（证据不足）

实例重启、抓取失败、没有基线、全站新增为 0 时，一律 inconclusive。

判定只依赖存储下来的 RoundRecord（含基线快照），换门槛只需两次二分
查找，不回源、不重新抓取、不逐桶重算。
"""

from __future__ import annotations

from bisect import bisect_left, bisect_right
from dataclasses import dataclass, field
from typing import Optional

GO = "go"
PAUSE = "pause"
INCONCLUSIVE = "inconclusive"

STATUS_TEXT = {
    GO: "可放量",
    PAUSE: "暂停",
    INCONCLUSIVE: "证据不足",
}


@dataclass(frozen=True)
class HistogramSnapshot:
    """一次抓取得到的单个 Histogram 快照。"""

    metric_name: str
    upper_bounds: tuple[float, ...]          # 有限桶边界，升序，不含 +Inf
    cumulative: tuple[int, ...]               # 长度 = len(bounds)+1，末位为 +Inf
    sample_count: int

    def to_dict(self) -> dict:
        return {
            "metric_name": self.metric_name,
            "upper_bounds": list(self.upper_bounds),
            "cumulative": list(self.cumulative),
            "sample_count": self.sample_count,
        }


@dataclass
class InstanceState:
    """一轮抓取中单个实例的结果。"""

    instance_id: str
    ok: bool
    snapshot: Optional[HistogramSnapshot] = None
    error: Optional[str] = None
    restarted: bool = False
    baseline_round_id: Optional[int] = None   # 用于相减的上一成功快照所属轮次
    # 上一轮成功快照本体；判定时逐桶相减必需，因此随轮次一起保存，
    # 使历史轮次换门槛试算无需回源。不参与 to_dict 输出，避免重复嵌套。
    baseline: Optional[HistogramSnapshot] = field(default=None, repr=False)

    def to_dict(self) -> dict:
        return {
            "instance_id": self.instance_id,
            "ok": self.ok,
            "restarted": self.restarted,
            "error": self.error,
            "baseline_round_id": self.baseline_round_id,
            "snapshot": self.snapshot.to_dict() if self.snapshot else None,
        }


@dataclass
class RoundRecord:
    """一轮抓取的完整记录，自包含基线信息，可随时离线复算。"""

    round_id: int
    started_at: str
    finished_at: str
    instances: list[InstanceState]
    valid: bool
    invalid_reason: Optional[str] = None

    def to_dict(self) -> dict:
        return {
            "round_id": self.round_id,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "valid": self.valid,
            "invalid_reason": self.invalid_reason,
            "instances": [i.to_dict() for i in self.instances],
        }


@dataclass
class InstanceEval:
    instance_id: str
    delta_total: int
    definite_pass: int
    possible_pass: int
    delta_cumulative: list[int]
    upper_bounds: list[float]

    def to_dict(self) -> dict:
        return {
            "instance_id": self.instance_id,
            "delta_total": self.delta_total,
            "definite_pass": self.definite_pass,
            "possible_pass": self.possible_pass,
            "delta_cumulative": self.delta_cumulative,
            "upper_bounds": self.upper_bounds,
        }


@dataclass
class Verdict:
    status: str
    reason: str
    threshold_seconds: float
    target_ratio: float
    total_new: int
    definite_pass: int
    possible_pass: int
    lower_ratio: Optional[float]
    upper_ratio: Optional[float]
    per_instance: list[InstanceEval] = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            "status": self.status,
            "status_text": STATUS_TEXT[self.status],
            "reason": self.reason,
            "threshold_seconds": self.threshold_seconds,
            "threshold_ms": self.threshold_seconds * 1000.0,
            "target_ratio": self.target_ratio,
            "total_new": self.total_new,
            "definite_pass": self.definite_pass,
            "possible_pass": self.possible_pass,
            "lower_ratio": self.lower_ratio,
            "upper_ratio": self.upper_ratio,
            "per_instance": [p.to_dict() for p in self.per_instance],
        }


def _inconclusive(reason: str, threshold_seconds: float, target_ratio: float) -> Verdict:
    return Verdict(
        status=INCONCLUSIVE,
        reason=reason,
        threshold_seconds=threshold_seconds,
        target_ratio=target_ratio,
        total_new=0,
        definite_pass=0,
        possible_pass=0,
        lower_ratio=None,
        upper_ratio=None,
    )


def pass_count_bounds(
    upper_bounds: tuple[float, ...],
    delta_cumulative: tuple[int, ...],
    delta_total: int,
    threshold: float,
) -> tuple[int, int]:
    """窗口内达标请求数的（必然，可能）上下界。

    O(log n) 两次二分查找，不逐桶遍历。
    """
    j = bisect_right(upper_bounds, threshold) - 1
    definite = delta_cumulative[j] if j >= 0 else 0
    k = bisect_left(upper_bounds, threshold)
    possible = delta_cumulative[k] if k < len(delta_cumulative) else delta_total
    return definite, possible


def _delta_snapshot(
    current: HistogramSnapshot, baseline: HistogramSnapshot
) -> tuple[tuple[float, ...], tuple[int, ...], int]:
    """同一分桶布局下两次快照逐桶相减（重启场景在调用前已被拦截）。"""
    bounds = current.upper_bounds
    base_cumulative = baseline.cumulative
    if len(base_cumulative) < len(current.cumulative):
        # 零观测基线只记录了 +Inf=0，没有有限桶行，按 0 补齐
        base_cumulative = (0,) * (
            len(current.cumulative) - len(base_cumulative)
        ) + base_cumulative
    delta = tuple(c - b for c, b in zip(current.cumulative, base_cumulative))
    total = current.sample_count - baseline.sample_count
    return bounds, delta, total


def evaluate(
    record: RoundRecord, threshold_seconds: float, target_ratio: float
) -> Verdict:
    """基于已存储的一轮记录做判定；纯计算，不产生任何网络访问。"""
    if threshold_seconds < 0:
        raise ValueError("threshold_seconds 必须 >= 0")
    if not 0.0 <= target_ratio <= 1.0:
        raise ValueError("target_ratio 必须落在 [0, 1]")

    if not record.valid:
        return _inconclusive(
            f"本轮抓取未采齐：{record.invalid_reason or '存在失败实例'}",
            threshold_seconds,
            target_ratio,
        )

    per_instance: list[InstanceEval] = []
    total_new = 0
    definite_sum = 0
    possible_sum = 0

    for st in record.instances:
        if not st.ok or st.snapshot is None:
            return _inconclusive(
                f"实例 {st.instance_id} 抓取失败：{st.error or '未知错误'}",
                threshold_seconds,
                target_ratio,
            )
        if st.restarted:
            return _inconclusive(
                f"实例 {st.instance_id} 发生重启（计数器回退或分桶变化），新旧数据不可比",
                threshold_seconds,
                target_ratio,
            )

    # 第一轮只建立基线，没有可相减的上一轮。
    missing_baseline = [
        st.instance_id for st in record.instances if st.baseline_round_id is None
    ]
    if missing_baseline:
        return _inconclusive(
            f"实例 {','.join(missing_baseline)} 尚无上一轮成功快照，本轮仅建立基线",
            threshold_seconds,
            target_ratio,
        )

    # 需要 baseline 快照本身才能相减。RoundRecord 在持久化层保证附带，
    # 这里通过实例状态上的 baseline 字段获取。
    for st in record.instances:
        assert st.baseline is not None  # 由装配层注入，见 web/scraper.py
        bounds, delta, total = _delta_snapshot(st.snapshot, st.baseline)
        if total < 0 or any(d < 0 for d in delta):
            return _inconclusive(
                f"实例 {st.instance_id} 计数器出现回退，按重启处理",
                threshold_seconds,
                target_ratio,
            )
        definite, possible = pass_count_bounds(
            bounds, delta, total, threshold_seconds
        )
        total_new += total
        definite_sum += definite
        possible_sum += possible
        per_instance.append(
            InstanceEval(
                instance_id=st.instance_id,
                delta_total=total,
                definite_pass=definite,
                possible_pass=possible,
                delta_cumulative=list(delta),
                upper_bounds=list(bounds),
            )
        )

    if total_new == 0:
        return _inconclusive(
            "两次抓取之间全站没有新增请求，无法评估",
            threshold_seconds,
            target_ratio,
        )

    lower_ratio = definite_sum / total_new
    upper_ratio = possible_sum / total_new

    # 严格按需求语义比较：下界 >= 目标即可放量；
    # 仅当上界 < 目标才暂停；其余（含上界恰好等于目标）为证据不足。
    if lower_ratio >= target_ratio:
        status, reason = GO, (
            f"达标比例下界 {lower_ratio:.4%} 已达到目标 {target_ratio:.4%}"
        )
    elif upper_ratio < target_ratio:
        status, reason = PAUSE, (
            f"达标比例上界 {upper_ratio:.4%} 仍低于目标 {target_ratio:.4%}"
        )
    else:
        status, reason = INCONCLUSIVE, (
            f"达标比例落在 [{lower_ratio:.4%}, {upper_ratio:.4%}]，"
            f"目标 {target_ratio:.4%} 落在该区间内，现有分桶精度不足以判定"
        )

    return Verdict(
        status=status,
        reason=reason,
        threshold_seconds=threshold_seconds,
        target_ratio=target_ratio,
        total_new=total_new,
        definite_pass=definite_sum,
        possible_pass=possible_sum,
        lower_ratio=lower_ratio,
        upper_ratio=upper_ratio,
        per_instance=per_instance,
    )
