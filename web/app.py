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
POST /api/sample-request  批量发单（每实例一次提交 + 少量补查调用）
POST /api/batch-status    凭 batch_id 补查批次完成数与状态
POST /api/control/restart 模拟实例重启（计数器清零，可换分桶）
POST /api/control/timeout 模拟下一次抓取超时/失败
GET  /api/instances       实例清单与当前模拟状态
"""

from __future__ import annotations

import asyncio
import os
import uuid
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

# 批量发单的 HTTP 调用预算：
# 提交调用超时（实例模拟应答丢失时会挂住，由这里先超时）
SUBMIT_TIMEOUT = 6.0
# 单次补查（长轮询）的等待与 httpx 超时
STATUS_WAIT_SECONDS = 10.0
STATUS_HTTP_TIMEOUT = 13.0
# 发单请求内长轮询总时长上限，到点未完成则返回 running，交页面手动补查
POLL_BUDGET_SECONDS = 45.0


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
    # 批次号：留空由核验页生成；显式传入时重复提交命中实例侧幂等
    batch_id: Optional[str] = Field(
        default=None, min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_-]+$"
    )
    # 模拟「接单后应答丢失」：实例照常接单执行，但提交响应不返回
    simulate_lost: bool = False


class BatchStatusBody(BaseModel):
    batch_id: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_-]+$")
    instance_id: Optional[str] = None
    wait_seconds: float = Field(default=0.0, ge=0.0, le=30.0)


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


# ---------------- 批量样例请求 ----------------
def _find_instance(instance_id: str) -> InstanceConfig:
    for cfg in store.instances:
        if cfg.instance_id == instance_id:
            return cfg
    raise HTTPException(404, f"未知实例 {instance_id}")


def _batch_url(cfg: InstanceConfig, batch_id: str) -> str:
    return f"{cfg.base_url.rstrip('/')}/work/batch/{batch_id}"


async def _query_batch(
    client: httpx.AsyncClient, cfg: InstanceConfig, batch_id: str, wait: float
) -> dict:
    """对单台实例补查一次批次状态（一次实际 HTTP 调用）。

    实例重启后批次表清空，实例返回 404，这里归一化为 status=unknown。
    """
    try:
        resp = await client.get(
            _batch_url(cfg, batch_id),
            params={"wait": wait},
            timeout=STATUS_HTTP_TIMEOUT,
        )
    except httpx.HTTPError as exc:
        # 连不上/超时：无法确认批次命运，按结果未知处理
        return {
            "instance_id": cfg.instance_id,
            "batch_id": batch_id,
            "status": "unknown",
            "error": f"补查请求失败: {exc!r}",
        }
    if resp.status_code == 404:
        return {
            "instance_id": cfg.instance_id,
            "batch_id": batch_id,
            "status": "unknown",
            "error": "实例查无此批次（实例可能已重启，结果未知）",
        }
    if resp.status_code >= 400:
        return {
            "instance_id": cfg.instance_id,
            "batch_id": batch_id,
            "status": "unknown",
            "error": f"实例返回 {resp.status_code}: {resp.text[:200]}",
        }
    payload = resp.json()
    # 实例的批次视图不带实例标识，由核验页按目标实例补齐
    payload["instance_id"] = cfg.instance_id
    payload.setdefault("batch_id", batch_id)
    return payload


async def _submit_one(
    client: httpx.AsyncClient,
    cfg: InstanceConfig,
    body: SampleRequestBody,
    batch_id: str,
) -> dict:
    """向一台实例提交批次并长轮询到批次完成（或预算/异常结束）。

    返回该实例的批次结果，http_calls 记录本过程对该实例的实际
    HTTP 调用总数（提交 + 每次补查各算一次）。
    """
    calls = 1
    submit_payload = {
        "batch_id": batch_id,
        "count": body.count,
        "latency_ms": body.latency_ms,
        "simulate_lost": body.simulate_lost,
    }
    try:
        resp = await client.post(
            f"{cfg.base_url.rstrip('/')}/work/batch",
            json=submit_payload,
            timeout=SUBMIT_TIMEOUT,
        )
    except httpx.TimeoutException:
        # 应答丢失模拟 / 网络超时：批次可能已接单，转入补查。
        # 占位状态不能是 unknown（那是补查后的终态），否则不会进入轮询。
        last = {
            "instance_id": cfg.instance_id,
            "batch_id": batch_id,
            "status": "submitting",
            "error": "提交响应超时（实例可能已接单，应答丢失），转入补查",
        }
    except httpx.HTTPError as exc:
        return {
            "instance_id": cfg.instance_id,
            "batch_id": batch_id,
            "status": "error",
            "error": f"提交请求失败: {exc!r}",
            "http_calls": calls,
        }
    else:
        if resp.status_code >= 400:
            return {
                "instance_id": cfg.instance_id,
                "batch_id": batch_id,
                "status": "error",
                "error": f"实例返回 {resp.status_code}: {resp.text[:200]}",
                "http_calls": calls,
            }
        last = resp.json()
        last["instance_id"] = cfg.instance_id
        last.setdefault("batch_id", batch_id)

    # 长轮询补查，直到批次完成或耗尽本次请求的轮询预算
    deadline = asyncio.get_event_loop().time() + POLL_BUDGET_SECONDS
    while last.get("status") not in ("completed", "error", "unknown"):
        remaining = deadline - asyncio.get_event_loop().time()
        if remaining <= 0:
            last["status"] = "running"
            last.setdefault(
                "error", "批次仍在执行，可凭 batch_id 在页面继续补查"
            )
            break
        wait = min(STATUS_WAIT_SECONDS, remaining)
        calls += 1
        last = await _query_batch(client, cfg, batch_id, wait)

    last["http_calls"] = calls
    return last


@app.post("/api/sample-request")
async def send_sample(body: SampleRequestBody):
    """批量发单：每台目标实例一次批量提交，后台逐条执行。

    与旧版逐条 /work 相比，N 条请求的跨容器 HTTP 调用数从 N 降为
    「1 次提交 + 少量长轮询补查」，正常跑 20 条时远少于 20 次。
    响应保留旧字段 results[].instance_id/ok/failed，并补充批次号、
    状态、完成数与实际调用总数。
    """
    targets = (
        [_find_instance(body.instance_id)]
        if body.instance_id
        else store.instances
    )
    # 全站发单时给每台实例各自的批次号，单实例发单时只生成一个
    batch_ids = {
        cfg.instance_id: body.batch_id or f"batch-{uuid.uuid4().hex[:12]}"
        for cfg in targets
    }
    results = []
    async with httpx.AsyncClient(timeout=SUBMIT_TIMEOUT) as client:
        for cfg in targets:
            item = await _submit_one(client, cfg, body, batch_ids[cfg.instance_id])
            results.append(item)

    # 兼容旧页面字段：ok/failed
    legacy = [
        {
            "instance_id": item["instance_id"],
            "ok": item.get("completed", 0),
            "failed": item.get("failed", 0),
        }
        for item in results
    ]
    return {
        "results": legacy,
        "batches": results,
        "total_http_calls": sum(item.get("http_calls", 0) for item in results),
    }


@app.post("/api/batch-status")
async def batch_status(body: BatchStatusBody):
    """值班员补查：凭 batch_id 查询原批次的完成数与状态。

    实例重启后查不到原批次时，单实例结果归一化为 status=unknown，
    页面显示「结果未知」。
    """
    targets = (
        [_find_instance(body.instance_id)]
        if body.instance_id
        else store.instances
    )
    results = []
    async with httpx.AsyncClient(timeout=STATUS_HTTP_TIMEOUT) as client:
        for cfg in targets:
            results.append(
                await _query_batch(
                    client, cfg, body.batch_id, body.wait_seconds
                )
            )
    for item in results:
        item.setdefault("http_calls", 1)
    return {
        "batch_id": body.batch_id,
        "results": results,
        "total_http_calls": len(results),
    }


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
