"""端到端自测。

启动两个真实 uvicorn 样例实例（v1/v2 两套分桶），核验页以 ASGI
进程内方式运行，覆盖：正常跨桶判定、换门槛离线试算、抓取超时、
抓取 500、实例重启/换桶、零新增流量。

运行（依赖见 web/requirements.txt）：
    python -m unittest tests.test_e2e -v
"""

import asyncio
import os
import socket
import subprocess
import sys
import time
import unittest
from urllib.request import urlopen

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

    async def asyncTearDown(self):
        await self.client.aclose()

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
