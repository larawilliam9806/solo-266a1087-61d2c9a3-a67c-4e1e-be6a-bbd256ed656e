"""带延迟 Histogram 的样例 HTTP 实例。

设计要点
========
* 用 prometheus_client 的 Histogram 记录请求延迟，但为了能模拟
  「滚动发布后新旧实例分桶不同」，不使用全局默认注册表，而是把
  CollectorRegistry 挂在 app.state 上——重启时直接丢弃旧注册表、
  用新的 BUCKETS 布局重建，累计计数同时清零，真实模拟进程重启。
* /control/fault 可让接下来 N 次 /metrics 抓取超时（慢速响应）
  或返回 500，模拟抓取失败；故障次数消耗完自动恢复。
* /work 接收 delay_ms，可人为制造落在任意桶区间的延迟；不传则
  按指数分布随机，便于产生跨桶流量。
* /work/batch 批量接单：一个批次只产生一次提交 HTTP 调用，实例在
  后台逐条执行，每完成一条立刻把实际耗时记入 Histogram；同一批次
  重复提交幂等、只执行一遍。支持 simulate_lost 模拟「接单后应答
  丢失」。/work/batch/{id} 用于补查批次进度，支持长轮询。
"""

from __future__ import annotations

import asyncio
import os
import random
from typing import Optional

from fastapi import FastAPI, Query, Request
from prometheus_client import CONTENT_TYPE_LATEST, Histogram, generate_latest
from pydantic import BaseModel, Field

# 样例实例以顶层模块 app:app 运行（uvicorn --app-dir sample_instance），
# batches.py 与 app.py 同目录，使用顶层导入而非包内相对导入。
from batches import BatchStore, now_iso, perf_counter

METRIC_NAME = os.getenv("METRIC_NAME", "http_request_duration_seconds")
INSTANCE_ID = os.getenv("INSTANCE_ID", "instance")

# 两套分桶布局，模拟滚动发布中旧版本(v1)与新版本(v2)的桶定义差异
LAYOUTS = {
    "v1": [0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5],
    "v2": [0.02, 0.05, 0.1, 0.2, 0.4, 0.8, 1.5, 3.0],
}


def _parse_buckets(raw: str) -> list[float]:
    return [float(x.strip()) for x in raw.split(",") if x.strip()]


DEFAULT_LAYOUT = os.getenv("BUCKET_LAYOUT", "v1")
if DEFAULT_LAYOUT not in LAYOUTS:
    # 也允许直接传桶边界列表
    LAYOUTS[DEFAULT_LAYOUT] = _parse_buckets(DEFAULT_LAYOUT)


class InstanceState:
    def __init__(self) -> None:
        self.lock = asyncio.Lock()
        self.registry = None
        self.histogram = None
        self.layout = DEFAULT_LAYOUT
        self.restarts = 0
        self.pending_timeouts = 0
        self.pending_errors = 0
        self.metrics_in_flight = 0
        self.batches = BatchStore()
        self._build_registry()

    def _build_registry(self) -> None:
        from prometheus_client import CollectorRegistry

        self.registry = CollectorRegistry()
        self.histogram = Histogram(
            METRIC_NAME,
            "HTTP request latency in seconds",
            labelnames=("instance",),
            buckets=LAYOUTS[self.layout],
            registry=self.registry,
        )

    def snapshot(self) -> dict:
        active = sum(
            1 for b in self.batches._batches.values() if b.status == "running"
        )
        return {
            "instance_id": INSTANCE_ID,
            "layout": self.layout,
            "restarts": self.restarts,
            "pending_timeouts": self.pending_timeouts,
            "pending_errors": self.pending_errors,
            "active_batches": active,
        }


app = FastAPI(title=f"sample-instance-{INSTANCE_ID}")
app.state.instance = InstanceState()
state: InstanceState = app.state.instance


class BatchBody(BaseModel):
    batch_id: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_-]+$")
    count: int = Field(ge=1, le=200)
    latency_ms: Optional[float] = Field(default=None, ge=0, le=60000)
    simulate_lost: bool = False


async def _run_one(delay_seconds: float) -> float:
    """执行单条工作并把实际耗时（秒）记入 Histogram，返回实际耗时。

    手动计时 + observe：仅在整条工作完整结束后才记账，任务被取消
    （实例重启）时不会留下半截样本。
    """
    started = perf_counter()
    await asyncio.sleep(delay_seconds)
    elapsed = perf_counter() - started
    state.histogram.labels(instance=INSTANCE_ID).observe(elapsed)
    return elapsed


@app.get("/health")
def health():
    return {"status": "ok", "instance": INSTANCE_ID}


@app.post("/work")
async def work(delay_ms: float | None = Query(default=None, ge=0, le=60000)):
    if delay_ms is None:
        # 指数分布，均值约 80ms，少量长尾自然跨越多个桶
        delay = random.expovariate(1.0 / 0.08)
        delay = min(delay, 4.0)
    else:
        delay = delay_ms / 1000.0

    with state.histogram.labels(instance=INSTANCE_ID).time():
        await asyncio.sleep(delay)
    return {"slept_seconds": delay, "instance": INSTANCE_ID}


@app.post("/work/batch")
async def submit_batch(body: BatchBody, request: Request):
    """批量接单（幂等）：同一 batch_id 重复提交只执行一遍。

    simulate_lost=True 时实例照常接单执行，但响应挂起不返回，
    模拟「接单后应答丢失」，由客户端超时后凭 batch_id 补查。
    客户端断开后本协程立即结束，不长期占用连接处理槽。
    """
    batch, created = await state.batches.submit(
        batch_id=body.batch_id,
        count=body.count,
        latency_ms=body.latency_ms,
        simulate_lost=body.simulate_lost,
        run_one=_run_one,
        now_iso=now_iso,
    )

    if body.simulate_lost:
        # 已接单（批次在后台跑），但故意不回响应；轮询客户端连接，
        # 抓取方超时断开后立即结束，最多挂 60s 兜底。
        deadline = asyncio.get_event_loop().time() + 60.0
        while asyncio.get_event_loop().time() < deadline:
            if await request.is_disconnected():
                from fastapi import Response

                return Response(status_code=200)
            await asyncio.sleep(0.1)

    payload = batch.to_dict()
    payload["accepted"] = created  # False 表示命中幂等、未重复执行
    return payload


@app.get("/work/batch/{batch_id}")
async def get_batch(
    batch_id: str,
    wait: float = Query(default=0.0, ge=0.0, le=30.0),
):
    """补查批次进度；wait>0 时长轮询，批次完成或等待超时即返回。"""
    from fastapi import HTTPException

    batch = state.batches.get(batch_id)
    if batch is None:
        # 实例重启后批次表已清空 -> 查无此批次
        raise HTTPException(404, f"批次 {batch_id} 不存在（实例可能已重启）")
    await state.batches.wait_until_done(batch, wait)
    return batch.to_dict()


@app.get("/metrics")
async def metrics(request: Request):
    from fastapi.responses import PlainTextResponse, Response

    async with state.lock:
        if state.pending_errors > 0:
            state.pending_errors -= 1
            return PlainTextResponse("simulated scrape failure", status_code=500)
        if state.pending_timeouts > 0:
            # 故障立即记账：抓取方会先超时断开。轮询连接状态，
            # 客户端一断开就结束，不占用锁阻塞下一轮抓取；
            # 若抓取方超时设置很长，则最多挂 30s 自动释放。
            state.pending_timeouts -= 1
            state.metrics_in_flight += 1
            deadline = asyncio.get_event_loop().time() + 30.0
            try:
                while asyncio.get_event_loop().time() < deadline:
                    if await request.is_disconnected():
                        break
                    await asyncio.sleep(0.1)
            finally:
                state.metrics_in_flight -= 1
            if await request.is_disconnected():
                # 客户端已断开，响应体已无意义，直接结束请求
                return Response(status_code=200)

    data = generate_latest(state.registry)
    return Response(content=data, media_type=CONTENT_TYPE_LATEST)


@app.post("/control/restart")
async def restart(layout: str | None = Query(default=None)):
    """模拟进程重启：丢弃注册表 -> 计数器清零，可同时换分桶布局。

    批次表同样是进程内状态，重启一并清空，旧批次补查将得到 404。
    """
    async with state.lock:
        if layout is not None:
            if layout not in LAYOUTS:
                from fastapi import HTTPException

                raise HTTPException(400, f"未知布局 {layout}，可选 {list(LAYOUTS)}")
            state.layout = layout
        await state.batches.reset()
        state._build_registry()
        state.restarts += 1
        state.pending_timeouts = 0
        state.pending_errors = 0
    return state.snapshot()


@app.post("/control/fault")
async def inject_fault(
    mode: str = Query("timeout", pattern="^(timeout|error500)$"),
    count: int = Query(1, ge=1, le=10),
):
    async with state.lock:
        if mode == "timeout":
            state.pending_timeouts += count
        else:
            state.pending_errors += count
    return state.snapshot()


@app.get("/control/state")
def control_state():
    return state.snapshot()
