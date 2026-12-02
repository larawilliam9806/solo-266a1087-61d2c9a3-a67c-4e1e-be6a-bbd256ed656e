"""抓取调度与轮次存储（内存态）。

每个实例维护「上一次成功抓取的快照」作为下一轮相减基线：

* 抓取失败的实例不更新基线——下一轮成功时，窗口自然覆盖失败期间；
* 实例重启（_count 回退）或分桶布局变化（滚动发布换了桶定义）时，
  旧基线作废、以新快照重建基线，并把本轮标记为证据不足；
* 每轮记录自包含基线快照，历史轮次换门槛试算不需要再回源。
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Optional

import httpx

from .evaluation import HistogramSnapshot, InstanceState, RoundRecord
from .promparser import MetricsParseError, parse_histogram


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


@dataclass(frozen=True)
class InstanceConfig:
    instance_id: str
    base_url: str
    metric_name: str


class ScrapeStore:
    def __init__(
        self,
        instances: list[InstanceConfig],
        timeout_seconds: float = 2.0,
        max_rounds: int = 100,
    ) -> None:
        self._instances = instances
        self._timeout = timeout_seconds
        self._max_rounds = max_rounds
        self._baselines: dict[str, HistogramSnapshot] = {}
        self._rounds: list[RoundRecord] = []
        self._next_round_id = 1
        self._lock = asyncio.Lock()

    @property
    def instances(self) -> list[InstanceConfig]:
        return list(self._instances)

    @property
    def rounds(self) -> list[RoundRecord]:
        return list(self._rounds)

    def get_round(self, round_id: int) -> Optional[RoundRecord]:
        for r in self._rounds:
            if r.round_id == round_id:
                return r
        return None

    def last_valid_round_id(self) -> Optional[int]:
        for r in reversed(self._rounds):
            if r.valid:
                return r.round_id
        return None

    async def _fetch_one(
        self, client: httpx.AsyncClient, cfg: InstanceConfig
    ) -> tuple[InstanceState, Optional[HistogramSnapshot]]:
        """返回 (本轮实例状态, 若成功则为新快照)。"""
        try:
            resp = await client.get(f"{cfg.base_url.rstrip('/')}/metrics")
            resp.raise_for_status()
            snapshot = parse_histogram(resp.text, cfg.metric_name)
        except httpx.TimeoutException as exc:
            return (
                InstanceState(cfg.instance_id, ok=False, error=f"抓取超时: {exc!r}"),
                None,
            )
        except httpx.HTTPError as exc:
            return (
                InstanceState(cfg.instance_id, ok=False, error=f"HTTP 错误: {exc!r}"),
                None,
            )
        except MetricsParseError as exc:
            return (
                InstanceState(cfg.instance_id, ok=False, error=f"指标解析失败: {exc}"),
                None,
            )

        baseline = self._baselines.get(cfg.instance_id)
        restarted = False
        if baseline is not None:
            count_rolled_back = snapshot.sample_count < baseline.sample_count
            # 零观测 Histogram 没有有限桶行；只有两侧都存在有限桶时
            # 比较布局才有意义，否则空->有桶只是首次产生流量。
            buckets_changed = (
                bool(baseline.upper_bounds)
                and bool(snapshot.upper_bounds)
                and snapshot.upper_bounds != baseline.upper_bounds
            )
            restarted = count_rolled_back or buckets_changed

        state = InstanceState(
            instance_id=cfg.instance_id,
            ok=True,
            snapshot=snapshot,
            restarted=restarted,
            baseline_round_id=None
            if baseline is None or restarted
            else self._round_id_of_baseline(cfg.instance_id),
            baseline=None if restarted else baseline,
        )
        return state, snapshot

    def _round_id_of_baseline(self, instance_id: str) -> Optional[int]:
        # 基线来自最近一次该实例成功的轮次
        for r in reversed(self._rounds):
            for st in r.instances:
                if st.instance_id == instance_id and st.ok:
                    return r.round_id
        return None

    async def perform_scrape(self) -> RoundRecord:
        """执行一轮抓取并落盘（内存）。串行化，避免自动/手动并发交错。"""
        async with self._lock:
            started = _now_iso()
            round_id = self._next_round_id
            self._next_round_id += 1
            async with httpx.AsyncClient(timeout=self._timeout) as client:
                results = await asyncio.gather(
                    *(self._fetch_one(client, cfg) for cfg in self._instances)
                )

            states: list[InstanceState] = []
            invalid_reasons: list[str] = []
            for (state, snapshot), cfg in zip(results, self._instances):
                if not state.ok:
                    invalid_reasons.append(
                        f"{cfg.instance_id} 抓取失败（{state.error}）"
                    )
                elif state.restarted:
                    invalid_reasons.append(
                        f"{cfg.instance_id} 重启或分桶布局变化，基线已重建"
                    )
                states.append(state)

                # 仅成功抓取才推进基线；重启时以新快照重建
                if snapshot is not None:
                    self._baselines[cfg.instance_id] = snapshot

            valid = not invalid_reasons
            record = RoundRecord(
                round_id=round_id,
                started_at=started,
                finished_at=_now_iso(),
                instances=states,
                valid=valid,
                invalid_reason=None if valid else "；".join(invalid_reasons),
            )
            self._rounds.append(record)
            if len(self._rounds) > self._max_rounds:
                del self._rounds[: -self._max_rounds]
            return record
