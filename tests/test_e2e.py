"""端到端自测。

启动两个真实 uvicorn 样例实例（v1/v2 两套分桶），核验页以 ASGI
进程内方式运行，覆盖：正常跨桶判定、换门槛离线试算、抓取超时、
抓取 500、实例重启/换桶、零新增流量。

运行（依赖见 web/requirements.txt）：
    python -m unittest tests.test_e2e -v
"""

import asyncio
import os
import re
import socket
import subprocess
import sys
import time
import unittest
from urllib.request import urlopen

import httpx

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _wait_ready(port: int, timeout: float = 20.0) -> None:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            with urlopen(f"http://127.0.0.1:{port}/health", timeout=1) as r:
                if r.status == 200:
                    return
        except OSError as exc:
            last = exc
        time.sleep(0.25)
    raise RuntimeError(f"实例 :{port} 未就绪: {last}")


class E2ETest(unittest.IsolatedAsyncioTestCase):
    proc_a = None
    proc_b = None
    port_a = None
    port_b = None
    client = None

    @classmethod
    def setUpClass(cls):
        cls.port_a = _free_port()
        cls.port_b = _free_port()
        env_base = dict(os.environ)
        cls.proc_a = subprocess.Popen(
            [
                sys.executable, "-m", "uvicorn", "app:app",
                "--host", "127.0.0.1", "--port", str(cls.port_a),
            ],
            cwd=os.path.join(ROOT, "sample_instance"),
            env={**env_base, "INSTANCE_ID": "instance-a", "BUCKET_LAYOUT": "v1"},
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        cls.proc_b = subprocess.Popen(
            [
                sys.executable, "-m", "uvicorn", "app:app",
                "--host", "127.0.0.1", "--port", str(cls.port_b),
            ],
            cwd=os.path.join(ROOT, "sample_instance"),
            env={**env_base, "INSTANCE_ID": "instance-b", "BUCKET_LAYOUT": "v2"},
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        _wait_ready(cls.port_a)
        _wait_ready(cls.port_b)

        # 核验页指向这两个本地实例后再导入 app
        os.environ["INSTANCES"] = (
            f"instance-a:http://127.0.0.1:{cls.port_a},"
            f"instance-b:http://127.0.0.1:{cls.port_b}"
        )
        os.environ["SCRAPE_TIMEOUT_SECONDS"] = "1.5"

    @classmethod
    def tearDownClass(cls):
        for p in (cls.proc_a, cls.proc_b):
            if p and p.poll() is None:
                p.terminate()
                try:
                    p.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait(timeout=5)
            if p and p.stdout is not None:
                p.stdout.close()

    async def asyncSetUp(self):
        import httpx
        from web.app import app

        self.transport = httpx.ASGITransport(app=app)
        self.client = httpx.AsyncClient(
            transport=self.transport, base_url="http://web"
        )
        # 直连真实样例实例的客户端
        self.http_client = httpx.AsyncClient(timeout=10.0)

    async def asyncTearDown(self):
        await self.client.aclose()
        await self.http_client.aclose()

    async def _post(self, path, **body):
        r = await self.client.post(path, json=body)
        self.assertEqual(r.status_code, 200, r.text)
        return r.json()

    async def test_full_flow(self):
        # 1) 首轮抓取：只建立基线，无窗口可判
        r1 = await self._post("/api/scrape")
        self.assertTrue(r1["valid"], r1)

        # 2) 基线之后立刻再抓、且无流量 -> 证据不足（全站没有新增请求）
        r_idle = await self._post("/api/scrape")
        v_idle = await self._post(
            "/api/evaluate",
            round_id=r_idle["round_id"],
            threshold_ms=200,
            target_percent=95,
        )
        self.assertEqual(v_idle["status"], "inconclusive")
        self.assertIn("没有新增请求", v_idle["reason"])

        # 3) 制造跨桶流量：每实例 4 个 80ms + 4 个 300ms
        for iid in ("instance-a", "instance-b"):
            for delay in (80, 300):
                await self._post(
                    "/api/sample-request",
                    instance_id=iid,
                    count=4,
                    latency_ms=delay,
                )

        # 4) 再抓一轮，两实例均采齐
        r2 = await self._post("/api/scrape")
        self.assertTrue(r2["valid"], r2)
        self.assertEqual(
            [i["instance_id"] for i in r2["instances"]],
            ["instance-a", "instance-b"],
        )

        # 5) 门槛 100ms（同时是 v1 的桶边界 0.1，也是 v2 的桶边界 0.1）
        #    每实例 8 个请求中 4 个 <=100ms，全站精确比例 50%
        v50 = await self._post(
            "/api/evaluate",
            round_id=r2["round_id"],
            threshold_ms=100,
            target_percent=50,
        )
        self.assertEqual(v50["status"], "go", v50["reason"])
        self.assertEqual(v50["total_new"], 16)
        self.assertAlmostEqual(v50["lower_ratio"], 0.5, places=6)
        self.assertAlmostEqual(v50["upper_ratio"], 0.5, places=6)
        self.assertEqual(sum(p["delta_total"] for p in v50["per_instance"]), 16)

        # 6) 门槛落在桶间隙 300ms：v1 边界 0.25/0.5，v2 边界 0.2/0.4
        #    每实例：必然达标 4（80ms），可能达标 8（含 300ms）
        #    全站区间 [50%, 100%]；目标 75% 落在区间内 -> 证据不足（跨桶判定）
        v_cross = await self._post(
            "/api/evaluate",
            round_id=r2["round_id"],
            threshold_ms=300,
            target_percent=75,
        )
        self.assertEqual(v_cross["status"], "inconclusive", v_cross["reason"])
        self.assertAlmostEqual(v_cross["lower_ratio"], 0.5, places=6)
        self.assertAlmostEqual(v_cross["upper_ratio"], 1.0, places=6)
        # 同一目标下，把门槛放宽到 500ms（两边界之上）-> 精确 100% -> 可放量
        v_loose = await self._post(
            "/api/evaluate",
            round_id=r2["round_id"],
            threshold_ms=500,
            target_percent=75,
        )
        self.assertEqual(v_loose["status"], "go", v_loose["reason"])
        # 门槛收紧到 10ms：上界 0 < 目标 -> 暂停
        v_tight = await self._post(
            "/api/evaluate",
            round_id=r2["round_id"],
            threshold_ms=10,
            target_percent=50,
        )
        self.assertEqual(v_tight["status"], "pause", v_tight["reason"])

        # 7) 换门槛试算不产生新抓取：轮次数保持不变
        rounds_before = (await self.client.get("/api/rounds")).json()
        n_before = len(rounds_before["rounds"])
        for t in (20, 60, 150, 250, 900):
            await self._post(
                "/api/evaluate",
                round_id=r2["round_id"],
                threshold_ms=t,
                target_percent=80,
            )
        rounds_after = (await self.client.get("/api/rounds")).json()
        self.assertEqual(len(rounds_after["rounds"]), n_before)

        # 8) 模拟抓取超时：下一轮整轮证据不足，且不影响对历史采齐轮次复算
        await self._post(
            "/api/control/timeout",
            instance_id="instance-a",
            mode="timeout",
            count=1,
        )
        r_to = await self._post("/api/scrape")
        self.assertFalse(r_to["valid"])
        self.assertIn("超时", r_to["invalid_reason"])
        v_old = await self._post(
            "/api/evaluate",
            round_id=r2["round_id"],
            threshold_ms=100,
            target_percent=50,
        )
        self.assertEqual(v_old["status"], "go")  # 历史轮次仍可试算

        # 故障消耗后自动恢复：下一轮重新采齐（基线已跨过失败窗口推进）
        r_ok = await self._post("/api/scrape")
        self.assertTrue(r_ok, r_ok)

        # 9) 模拟抓取 500
        await self._post(
            "/api/control/timeout",
            instance_id="instance-b",
            mode="error500",
            count=1,
        )
        r_500 = await self._post("/api/scrape")
        self.assertFalse(r_500["valid"])
        self.assertIn("500", r_500["invalid_reason"])

        # 10) 实例重启 + 换分桶布局：检测为重启，证据不足
        await self._post(
            "/api/control/restart",
            instance_id="instance-b",
            bucket_layout="v1",
        )
        r_restart = await self._post("/api/scrape")
        self.assertFalse(r_restart["valid"])
        self.assertIn("重启", r_restart["invalid_reason"])

        # 11) 重启后新一轮只建立基线；再来流量+抓取后恢复正常判定
        r_base = await self._post("/api/scrape")
        self.assertTrue(r_base["valid"], r_base)
        await self._post(
            "/api/sample-request",
            instance_id="instance-b",
            count=2,
            latency_ms=80,
        )
        r_recover = await self._post("/api/scrape")
        self.assertTrue(r_recover["valid"], r_recover)
        v_recover = await self._post(
            "/api/evaluate",
            round_id=r_recover["round_id"],
            threshold_ms=100,
            target_percent=50,
        )
        # B 新增 2 个全达标；A 无新增 -> 全站比例仍由 B 决定
        self.assertEqual(v_recover["total_new"], 2)
        self.assertEqual(v_recover["status"], "go", v_recover["reason"])

    async def _get_metric_count(self, port: int) -> int:
        r = await self.http_client.get(f"http://127.0.0.1:{port}/metrics")
        self.assertEqual(r.status_code, 200, r.text)
        m = re.search(
            r"http_request_duration_seconds_count\{[^}]*\}\s+(\d+)", r.text
        )
        self.assertIsNotNone(m, r.text)
        return int(m.group(1))

    async def _instance_post(self, port: int, path, **kwargs):
        return await self.http_client.post(
            f"http://127.0.0.1:{port}{path}", **kwargs
        )

    async def _instance_get(self, port: int, path, **kwargs):
        return await self.http_client.get(
            f"http://127.0.0.1:{port}{path}", **kwargs
        )

    async def test_batch_submit_uses_fewer_http_calls_than_requests(self):
        # 批量发单：20 条请求只产生 1 次提交（批次秒回即完成，无需补查）
        r = await self._post(
            "/api/sample-request",
            instance_id="instance-a",
            count=20,
            latency_ms=5,
        )
        self.assertEqual(len(r["batches"]), 1)
        b = r["batches"][0]
        self.assertEqual(b["status"], "completed")
        self.assertEqual(b["completed"], 20)
        self.assertEqual(b["failed"], 0)
        self.assertEqual(len(b["durations_seconds"]), 20)
        self.assertLess(
            r["total_http_calls"],
            20,
            f"20 条请求实际调用 {r['total_http_calls']} 次，应少于 20",
        )
        # 仅「1 次提交 + 至多 1 次长轮询补查」，与条数无关
        self.assertLessEqual(b["http_calls"], 2)
        # 旧字段保留
        self.assertEqual(r["results"][0]["instance_id"], "instance-a")
        self.assertEqual(r["results"][0]["ok"], 20)
        self.assertEqual(r["results"][0]["failed"], 0)
        # 每条实际耗时都已记入 /metrics
        self.assertGreaterEqual(await self._get_metric_count(self.port_a), 20)

    async def test_batch_progress_visible_mid_run(self):
        # 长延迟批次：执行中途补查能看到部分完成，/metrics 同步可见已完成样本
        bid = "midrun-batch-001"
        resp = await self._instance_post(
            self.port_b,
            "/work/batch",
            json={"batch_id": bid, "count": 6, "latency_ms": 120},
        )
        self.assertEqual(resp.status_code, 200, resp.text)
        await asyncio.sleep(0.30)
        mid = (
            await self._instance_get(self.port_b, f"/work/batch/{bid}")
        ).json()
        self.assertEqual(mid["status"], "running")
        self.assertGreaterEqual(mid["completed"], 1)
        self.assertLess(mid["completed"], 6)
        # 中途抓取 /metrics 能看到已完成的样本数
        count_now = await self._get_metric_count(self.port_b)
        self.assertGreaterEqual(count_now, mid["completed"])
        # 长轮询补查能等到完成
        done = (
            await self._instance_get(
                self.port_b, f"/work/batch/{bid}", params={"wait": 5}
            )
        ).json()
        self.assertEqual(done["status"], "completed")
        self.assertEqual(done["completed"], 6)
        self.assertEqual(len(done["durations_seconds"]), 6)

    async def test_batch_resubmit_is_idempotent(self):
        # 同一实例重启前，重复提交同一批次只执行一遍
        bid = "idempotent-batch-001"
        first = (
            await self._instance_post(
                self.port_a,
                "/work/batch",
                json={"batch_id": bid, "count": 4, "latency_ms": 10},
            )
        ).json()
        self.assertTrue(first["accepted"])
        await asyncio.sleep(0.2)
        count_after_first = await self._get_metric_count(self.port_a)

        second = (
            await self._instance_post(
                self.port_a,
                "/work/batch",
                json={"batch_id": bid, "count": 4, "latency_ms": 10},
            )
        ).json()
        self.assertFalse(second["accepted"])  # 命中幂等
        self.assertEqual(second["status"], "completed")
        self.assertEqual(second["completed"], 4)  # 仍是首批的 4 条
        await asyncio.sleep(0.2)
        # Histogram 没有新增样本：重复提交没有执行第二遍
        self.assertEqual(
            await self._get_metric_count(self.port_a), count_after_first
        )

        # 经核验页用显式 batch_id 重发同样命中幂等，且只产生一次 HTTP 调用
        r = await self._post(
            "/api/sample-request",
            instance_id="instance-a",
            count=4,
            latency_ms=10,
            batch_id=bid,
        )
        self.assertEqual(r["batches"][0]["http_calls"], 1)
        self.assertEqual(
            await self._get_metric_count(self.port_a), count_after_first
        )

    async def test_lost_response_then_requery_completes(self):
        # 模拟接单后应答丢失：提交超时，但批次照常执行，补查可得完成数
        bid = "lost-reply-batch-001"
        with self.assertRaises(httpx.ReadTimeout):
            await self._instance_post(
                self.port_a,
                "/work/batch",
                json={
                    "batch_id": bid,
                    "count": 5,
                    "latency_ms": 10,
                    "simulate_lost": True,
                },
                timeout=0.8,
            )
        # 实例已接单：补查原批次
        got = (
            await self._instance_get(
                self.port_a, f"/work/batch/{bid}", params={"wait": 5}
            )
        ).json()
        self.assertEqual(got["status"], "completed")
        self.assertEqual(got["completed"], 5)

        # 经核验页走完整链路：提交超时 -> 自动长轮询补查 -> completed
        r = await self._post(
            "/api/sample-request",
            instance_id="instance-b",
            count=3,
            latency_ms=5,
            simulate_lost=True,
        )
        b = r["batches"][0]
        self.assertEqual(b["status"], "completed")
        self.assertEqual(b["completed"], 3)
        self.assertGreaterEqual(b["http_calls"], 2)  # 提交 1 次 + 至少补查 1 次
        # 补查接口同样可查
        q = await self._post(
            "/api/batch-status",
            instance_id="instance-b",
            batch_id=b["batch_id"],
            wait_seconds=2,
        )
        self.assertEqual(q["results"][0]["status"], "completed")
        self.assertEqual(q["results"][0]["completed"], 3)
        self.assertEqual(q["total_http_calls"], 1)

    async def test_batch_unknown_after_instance_restart(self):
        # 先建批次并完成，再重启实例：重启后查不到原批次 -> 结果未知
        bid = "restart-lost-batch-001"
        resp = await self._instance_post(
            self.port_b,
            "/work/batch",
            json={"batch_id": bid, "count": 2, "latency_ms": 5},
        )
        self.assertEqual(resp.status_code, 200)
        await self._post(
            "/api/control/restart",
            instance_id="instance-b",
            bucket_layout="v2",
        )
        # 直连实例：404
        r404 = await self._instance_get(self.port_b, f"/work/batch/{bid}")
        self.assertEqual(r404.status_code, 404)
        # 经核验页补查：归一化为 unknown（结果未知）
        q = await self._post(
            "/api/batch-status",
            instance_id="instance-b",
            batch_id=bid,
        )
        self.assertEqual(q["results"][0]["status"], "unknown")
        self.assertIn("重启", q["results"][0]["error"])

    async def test_single_work_endpoint_preserved(self):
        # 保留 /work 单条调用语义
        before = await self._get_metric_count(self.port_a)
        r = await self.http_client.post(
            f"http://127.0.0.1:{self.port_a}/work",
            params={"delay_ms": 5},
        )
        self.assertEqual(r.status_code, 200)
        payload = r.json()
        self.assertEqual(payload["instance"], "instance-a")
        self.assertIn("slept_seconds", payload)
        self.assertEqual(await self._get_metric_count(self.port_a), before + 1)

    async def test_sampler_start_stop(self):
        s = await self._post("/api/sampler/start", interval_seconds=1)
        self.assertTrue(s["running"])
        await asyncio.sleep(2.2)
        s = (await self.client.get("/api/sampler")).json()
        self.assertTrue(s["running"])
        rounds = (await self.client.get("/api/rounds")).json()
        self.assertGreaterEqual(len(rounds["rounds"]), 1)
        s = await self._post("/api/sampler/stop")
        self.assertFalse(s["running"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
