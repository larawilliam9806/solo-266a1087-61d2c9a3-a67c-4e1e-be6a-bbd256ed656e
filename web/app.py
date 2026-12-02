"""放量核验页 FastAPI 应用。

路由总览
========
GET  /                 核验页（静态 HTML/JS）
POST /api/sampler/start   开始后台定时取样
POST /api/sampler/stop    停止后台取样
GET  /api/sampler         取样器状态
POST /api/scrape          立即手动抓取一轮
GET  /api/rounds          轮次列表
GET  /api/rounds/{id}     单轮详情（含快照，用于复算）
POST /api/evaluate        对已存储轮次换门槛/目标试算（不回源）
POST /api/sample-request  向实例发送样例请求
POST /api/control/restart 模拟实例重启（计数器清零，可换分桶）
POST /api/control/timeout 模拟下一次抓取超时/失败
GET  /api/instances       实例清单与当前模拟状态
"""

from __future__ import annotations

import asyncio
import os
from contextlib import asynccontextmanager
from typing import Optional

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .evaluation import evaluate
from .scraper import InstanceConfig, ScrapeStore

METRIC_NAME = os.getenv("METRIC_NAME", "http_request_duration_seconds")
SCRAPE_TIMEOUT = float(os.getenv("SCRAPE_TIMEOUT_SECONDS", "2.0"))
DEFAULT_INTERVAL = float(os.getenv("SCRAPE_INTERVAL_SECONDS", "5.0"))


def _build_instances() -> list[InstanceConfig]:
    # 环境变量 INSTANCES=id1:url1,id2:url2
    raw = os.getenv(
        "INSTANCES",
        "instance-a:http://instance-a:8000,instance-b:http://instance-b:8000",
    )
    configs = []
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        instance_id, _, url = item.partition(":")
        if not url:
            raise RuntimeError(f"INSTANCES 配置非法: {item!r}")
        configs.append(
            InstanceConfig(
                instance_id=instance_id.strip(),
                base_url=url.strip(),
                metric_name=METRIC_NAME,
            )
        )
    if len(configs) < 2:
        raise RuntimeError("至少需要配置两个实例")
    return configs


class Sampler:
    def __init__(self, store: ScrapeStore) -> None:
        self._store = store
        self._task: Optional[asyncio.Task] = None
        self._interval = DEFAULT_INTERVAL
        self._started_at: Optional[str] = None

    @property
    def running(self) -> bool:
        return self._task is not None and not self._task.done()

    def start(self, interval: float) -> None:
        if self.running:
            return
        self._interval = interval
        self._task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        if not self.running:
            return
        self._task.cancel()
        try:
            await self._task
        except asyncio.CancelledError:
            pass
        self._task = None

    def status(self) -> dict:
        return {
            "running": self.running,
            "interval_seconds": self._interval,
            "started_at": self._started_at,
        }

    async def _loop(self) -> None:
        from datetime import datetime, timezone

        self._started_at = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
        while True:
            try:
                await self._store.perform_scrape()
            except Exception:  # 单轮异常不杀死循环
                pass
            await asyncio.sleep(self._interval)


store = ScrapeStore(_build_instances(), timeout_seconds=SCRAPE_TIMEOUT)
sampler = Sampler(store)


@asynccontextmanager
async def lifespan(app: FastAPI):
    yield
    await sampler.stop()


app = FastAPI(title="滚动发布放量核验", lifespan=lifespan)


# ---------------- 请求模型 ----------------
class StartBody(BaseModel):
    interval_seconds: float = Field(default=DEFAULT_INTERVAL, gt=0, le=3600)


class EvaluateBody(BaseModel):
    round_id: Optional[int] = None
    threshold_ms: float = Field(ge=0)
    target_percent: float = Field(gt=0, le=100)


class SampleRequestBody(BaseModel):
    instance_id: Optional[str] = None
    count: int = Field(default=1, ge=1, le=200)
    latency_ms: Optional[float] = Field(default=None, ge=0, le=60000)


class RestartBody(BaseModel):
    instance_id: str
    bucket_layout: Optional[str] = Field(
        default=None, pattern="^(v1|v2)$"
    )  # 不传则保持原布局


class TimeoutBody(BaseModel):
    instance_id: str
    mode: str = Field(default="timeout", pattern="^(timeout|error500)$")
    count: int = Field(default=1, ge=1, le=10)


# ---------------- 取样/抓取 ----------------
@app.post("/api/sampler/start")
async def start_sampler(body: StartBody):
    sampler.start(body.interval_seconds)
    return sampler.status()


@app.post("/api/sampler/stop")
async def stop_sampler():
    await sampler.stop()
    return sampler.status()


@app.get("/api/sampler")
def sampler_status():
    return sampler.status()


@app.post("/api/scrape")
async def manual_scrape():
    record = await store.perform_scrape()
    return record.to_dict()


@app.get("/api/rounds")
def list_rounds():
    return {
        "rounds": [r.to_dict() for r in reversed(store.rounds)],
        "last_valid_round_id": store.last_valid_round_id(),
    }


@app.get("/api/rounds/{round_id}")
def get_round(round_id: int):
    record = store.get_round(round_id)
    if record is None:
        raise HTTPException(404, "轮次不存在")
    return record.to_dict()


# ---------------- 判定（纯本地复算，不回源） ----------------
@app.post("/api/evaluate")
def evaluate_round(body: EvaluateBody):
    round_id = (
        body.round_id
        if body.round_id is not None
        else store.last_valid_round_id()
    )
    if round_id is None:
        raise HTTPException(409, "尚无采齐的轮次可供试算")
    record = store.get_round(round_id)
    if record is None:
        raise HTTPException(404, "轮次不存在")
    verdict = evaluate(
        record,
        threshold_seconds=body.threshold_ms / 1000.0,
        target_ratio=body.target_percent / 100.0,
    )
    payload = verdict.to_dict()
    payload["round_id"] = round_id
    return payload


# ---------------- 样例请求 ----------------
def _find_instance(instance_id: str) -> InstanceConfig:
    for cfg in store.instances:
        if cfg.instance_id == instance_id:
            return cfg
    raise HTTPException(404, f"未知实例 {instance_id}")


@app.post("/api/sample-request")
async def send_sample(body: SampleRequestBody):
    targets = (
        [_find_instance(body.instance_id)]
        if body.instance_id
        else store.instances
    )
    results = []
    async with httpx.AsyncClient(timeout=30.0) as client:
        for cfg in targets:
            ok = fail = 0
            for _ in range(body.count):
                try:
                    resp = await client.post(
                        f"{cfg.base_url.rstrip('/')}/work",
                        params={"delay_ms": body.latency_ms}
                        if body.latency_ms is not None
                        else None,
                    )
                    if resp.status_code < 400:
                        ok += 1
                    else:
                        fail += 1
                except httpx.HTTPError:
                    fail += 1
            results.append(
                {"instance_id": cfg.instance_id, "ok": ok, "failed": fail}
            )
    return {"results": results}


# ---------------- 故障/重启模拟 ----------------
@app.post("/api/control/restart")
async def simulate_restart(body: RestartBody):
    cfg = _find_instance(body.instance_id)
    async with httpx.AsyncClient(timeout=5.0) as client:
        resp = await client.post(
            f"{cfg.base_url.rstrip('/')}/control/restart",
            params={"layout": body.bucket_layout}
            if body.bucket_layout
            else None,
        )
        if resp.status_code >= 400:
            raise HTTPException(502, f"实例返回 {resp.status_code}: {resp.text}")
        return resp.json()


@app.post("/api/control/timeout")
async def simulate_timeout(body: TimeoutBody):
    cfg = _find_instance(body.instance_id)
    async with httpx.AsyncClient(timeout=5.0) as client:
        resp = await client.post(
            f"{cfg.base_url.rstrip('/')}/control/fault",
            params={"mode": body.mode, "count": body.count},
        )
        if resp.status_code >= 400:
            raise HTTPException(502, f"实例返回 {resp.status_code}: {resp.text}")
        return resp.json()


@app.get("/api/instances")
async def list_instances():
    out = []
    async with httpx.AsyncClient(timeout=3.0) as client:
        for cfg in store.instances:
            item = {
                "instance_id": cfg.instance_id,
                "base_url": cfg.base_url,
                "reachable": False,
                "fault": None,
                "layout": None,
                "count": None,
            }
            try:
                resp = await client.get(f"{cfg.base_url.rstrip('/')}/control/state")
                if resp.status_code < 400:
                    item.update(resp.json())
                    item["reachable"] = True
            except httpx.HTTPError:
                pass
            out.append(item)
    return {"instances": out}


# ---------------- 静态页 ----------------
STATIC_DIR = os.path.join(os.path.dirname(__file__), "static")
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


@app.get("/")
def index():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"))
