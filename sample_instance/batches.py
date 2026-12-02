"""样例实例的批量接单（批次）管理。

设计要点
========
* 批次提交走幂等：同一实例进程内，同一个 ``batch_id`` 重复提交只返回
  既有批次，不会再执行第二遍；
* 批次在后台逐条执行，每完成一条立刻把实际耗时写入 Prometheus
  Histogram，因此批次执行中途抓取 ``/metrics`` 也能看到已完成样本；
* 批次状态保存在进程内存中；实例重启（/control/restart）即丢弃全部
  批次——重启后再查原批次会查不到，由调用方按“结果未知”处理；
* 可选模拟「接单后应答丢失」：实例已经接单（批次照常执行），但提交
  响应挂起不返回，由客户端超时，值班员之后凭 batch_id 补查。
"""

from __future__ import annotations

import asyncio
import random
import time
import uuid
from dataclasses import dataclass, field
from typing import Optional


def resolve_delay(latency_ms: Optional[float]) -> float:
    """与单条 /work 完全一致的延迟语义。"""
    if latency_ms is None:
        delay = random.expovariate(1.0 / 0.08)
        return min(delay, 4.0)
    return latency_ms / 1000.0


@dataclass
class BatchState:
    batch_id: str
    total: int
    latency_ms: Optional[float]
    simulate_lost: bool = False
    completed: int = 0
    failed: int = 0
    durations_seconds: list[float] = field(default_factory=list)
    started_at: Optional[str] = None
    finished_at: Optional[str] = None
    task: Optional[asyncio.Task] = field(default=None, repr=False)
    _done_event: Optional[asyncio.Event] = field(default=None, repr=False)

    @property
    def status(self) -> str:
        if self.task is None:
            return "accepted"
        return "completed" if self.task.done() else "running"

    @property
    def done_event(self) -> asyncio.Event:
        if self._done_event is None:
            self._done_event = asyncio.Event()
            if self.status == "completed":
                self._done_event.set()
        return self._done_event

    def to_dict(self) -> dict:
        return {
            "batch_id": self.batch_id,
            "status": self.status,
            "total": self.total,
            "completed": self.completed,
            "failed": self.failed,
            "latency_ms": self.latency_ms,
            "simulate_lost": self.simulate_lost,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "durations_seconds": list(self.durations_seconds),
        }


class BatchStore:
    """进程内批次表；重启清空。"""

    def __init__(self) -> None:
        self._batches: dict[str, BatchState] = {}
        self._lock = asyncio.Lock()

    def get(self, batch_id: str) -> Optional[BatchState]:
        return self._batches.get(batch_id)

    async def submit(
        self,
        batch_id: str,
        count: int,
        latency_ms: Optional[float],
        simulate_lost: bool,
        run_one,
        now_iso,
    ) -> tuple[BatchState, bool]:
        """幂等提交。返回 (批次状态, 是否新建)。

        ``run_one(delay_seconds)`` 由装配层提供：执行单条工作并把实际
        耗时记入 Histogram。
        """
        async with self._lock:
            existing = self._batches.get(batch_id)
            if existing is not None:
                return existing, False
            batch = BatchState(
                batch_id=batch_id,
                total=count,
                latency_ms=latency_ms,
                simulate_lost=simulate_lost,
                started_at=now_iso(),
            )
            batch.task = asyncio.create_task(
                self._run(batch, run_one, now_iso)
            )
            self._batches[batch_id] = batch
            return batch, True

    async def _run(self, batch: BatchState, run_one, now_iso) -> None:
        try:
            for _ in range(batch.total):
                delay = resolve_delay(batch.latency_ms)
                try:
                    measured = await run_one(delay)
                    batch.durations_seconds.append(measured)
                    batch.completed += 1
                except Exception:
                    # 逐条执行：单条失败不阻断整批，失败数单独统计
                    batch.failed += 1
        finally:
            batch.finished_at = now_iso()
            batch.done_event.set()

    async def wait_until_done(self, batch: BatchState, timeout: float) -> bool:
        """长轮询等待：批次完成或超时返回；返回是否已完成。"""
        try:
            await asyncio.wait_for(batch.done_event.wait(), timeout=max(timeout, 0.0))
        except asyncio.TimeoutError:
            pass
        return batch.status == "completed"

    async def reset(self) -> None:
        """实例重启：取消在跑批次并清空批次表。"""
        async with self._lock:
            for batch in self._batches.values():
                if batch.task is not None and not batch.task.done():
                    batch.task.cancel()
            self._batches.clear()


def new_batch_id() -> str:
    return f"batch-{uuid.uuid4().hex[:12]}"


def now_iso() -> str:
    from datetime import datetime, timezone

    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def perf_counter() -> float:
    return time.perf_counter()
