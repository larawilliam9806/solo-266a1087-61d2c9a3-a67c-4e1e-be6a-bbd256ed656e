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
"""

from __future__ import annotations

import asyncio
import os
import random

from fastapi import FastAPI, Query, Request
from prometheus_client import CONTENT_TYPE_LATEST, Histogram, generate_latest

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
        return {
            "instance_id": INSTANCE_ID,
            "layout": self.layout,
            "restarts": self.restarts,
            "pending_timeouts": self.pending_timeouts,
            "pending_errors": self.pending_errors,
        }


app = FastAPI(title=f"sample-instance-{INSTANCE_ID}")
app.state.instance = InstanceState()
state: InstanceState = app.state.instance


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
    """模拟进程重启：丢弃注册表 -> 计数器清零，可同时换分桶布局。"""
    async with state.lock:
        if layout is not None:
            if layout not in LAYOUTS:
                from fastapi import HTTPException

                raise HTTPException(400, f"未知布局 {layout}，可选 {list(LAYOUTS)}")
            state.layout = layout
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
