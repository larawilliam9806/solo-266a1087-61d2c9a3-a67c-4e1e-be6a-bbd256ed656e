# 滚动发布放量核验页

滚动发布期间，新旧版本实例的 Prometheus 延迟分桶（`le` 边界）可能不同。
本工具用两次抓取之间的**新增累计桶**计算全站延迟达标比例的**上下界**，
在分桶精度不足时也能给出可证明的放量/暂停结论。

## 判定原理

Prometheus Histogram 暴露的是累计桶：`C_i = 延迟 <= b_i 的累计请求数`，
末位 `+Inf` 桶等于 `_count`。同一实例、同一分桶布局下，两次成功抓取
逐桶相减即得到窗口内新增请求的分布。

给定延迟门槛 T（秒），令桶边界数组为 `bounds`：

- `j = bisect_right(bounds, T) - 1` → 窗口内 `C_j` 个请求**必然**达标
  （延迟 <= b_j <= T），构成达标下界；
- `k = bisect_left(bounds, T)` → 窗口内 `C_k` 个请求**可能**达标
  （边界 b_k >= T 的桶里可能混入 <= T 的请求），构成达标上界；
- T 恰好落在桶边界上时 `j+1 == k`，上下界相等，结果为精确值；
- 各实例的必然达标数、可能达标数、新增总数分别求和后：

```
lower_ratio = 必然达标总数 / 全站新增总数
upper_ratio = 可能达标总数 / 全站新增总数

lower_ratio >= 目标  -> 可放量 (go)
upper_ratio <  目标  -> 暂停 (pause)
其余                  -> 证据不足 (inconclusive)
```

以下情况一律**证据不足**，不做猜测：

- 实例重启（`_count` 回退）或分桶布局变化（滚动发布换了桶定义），
  旧基线作废并以新快照重建；
- 任一实例抓取超时 / HTTP 500 / 指标解析失败；
- 首轮抓取仅建立基线、无上一轮可相减；
- 两次抓取之间全站新增请求数为 0。

**离线复算**：每轮记录自包含上一轮基线快照，换门槛/目标只做两次二分
查找（O(log 桶数)），不回源、不重新抓取、不逐桶重算。

## 目录结构

```
web/                 核验页（FastAPI）
  evaluation.py      纯函数判定引擎 + 数据模型（无 IO，可单测）
  promparser.py      Prometheus 文本格式 Histogram 解析（标准库）
  scraper.py         并发抓取、重启检测、轮次存储
  app.py             HTTP 路由、后台定时取样、故障模拟代理、批量发单/补查
  static/            原生 HTML/JS/CSS 页面
sample_instance/     样例 HTTP 实例（FastAPI + prometheus_client）
  app.py             /work 单条流量；/work/batch 批量接单（幂等、可模拟
                     应答丢失）；/work/batch/{id} 补查批次进度；
                     /metrics 暴露 Histogram；/control/restart 模拟重启
                     +换桶（同时清空批次表）；/control/fault 模拟抓取超时或 500
  batches.py         进程内批次管理：幂等提交、后台逐条执行、长轮询补查
tests/               判定引擎/解析器单测 + 三进程端到端自测
docker-compose.yml   instance-a(v1 桶) + instance-b(v2 桶) + web
```

两套分桶布局（模拟新旧版本桶定义差异）：

| 布局 | 桶边界（秒） |
| --- | --- |
| v1 | 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5 |
| v2 | 0.02, 0.05, 0.1, 0.2, 0.4, 0.8, 1.5, 3.0 |

## 用 Docker Compose 启动

```bash
docker compose up --build
# 核验页     http://localhost:8080
# 实例 A 指标 http://localhost:8001/metrics
# 实例 B 指标 http://localhost:8002/metrics
```

页面操作顺序：

1. **取样**：设置间隔后「开始取样」，或随时「立即抓取一轮」，可「结束取样」；
2. **样例流量（批量发单）**：选择全站或单实例、每实例条数、可选固定延迟
   （留空按指数分布随机）；批次号可留空自动生成，也可手填以重发同一批次；
   勾选「模拟接单后应答丢失」可演练丢应答；发单后按实例显示本批实际 HTTP
   调用总数，并可在下方凭批次号「补查批次进度」；
3. **故障模拟**：重启实例（可切换 v1/v2 桶布局）、让下一次抓取超时或返回 500；
4. **放量判定**：选轮次、填延迟门槛(ms)与目标达标比例(%)，点「试算」。
   门槛/目标改动会自动重新试算，不产生新抓取；
5. **轮次列表**：每轮标注「采齐 / 证据不足」及原因。

## 批量发单语义（替代逐条 /work）

旧实现对每条样例请求都跨容器调用一次实例的 `/work`，N 条即 N 次 HTTP 调用。
现改为**批量接单**：

- `POST /work/batch`（实例侧）：一个批次一次 HTTP 调用完成提交，实例在后台
  **逐条执行**，每完成一条立刻把实际耗时 `observe` 进 Histogram——批次执行
  中途抓取 `/metrics` 也能看到已完成的样本；
- 同一实例进程内，相同 `batch_id` 重复提交命中**幂等**，只返回既有批次、
  不会执行第二遍；实例重启（`/control/restart`）清空批次表；
- `GET /work/batch/{batch_id}?wait=`：补查批次完成数与状态，`wait>0` 时长轮询；
  实例重启后批次不存在返回 404，核验页归一化为 `status=unknown`（结果未知）；
- `simulate_lost=true` 时实例照常接单执行但挂起提交响应，模拟「接单后应答
  丢失」，值班员超时后凭批次号补查原批次的完成数与状态；
- 核验页 `POST /api/sample-request` 沿用网页的目标、条数、延迟选项，内部改为
  「每实例 1 次提交 + 少量长轮询补查」，响应保留旧字段
  `results[].instance_id/ok/failed`，并新增 `batches[]`（含 `batch_id`、
  `status`、`completed`、`durations_seconds`、`http_calls`）与
  `total_http_calls`；正常跑 20 条时每实例仅 1~2 次调用，全站也远少于 20；
- `POST /api/batch-status`：核验页补查代理，按实例返回批次状态，重启丢失时
  显示「结果未知」；
- 单条 `POST /work` 原样保留，语义与字段不变。

## 本地无 Docker 时运行

```bash
pip install -r web/requirements.txt -r sample_instance/requirements.txt

# 终端 1 / 2：两个样例实例（不同桶布局）
INSTANCE_ID=instance-a BUCKET_LAYOUT=v1 \
  uvicorn app:app --app-dir sample_instance --port 8001
INSTANCE_ID=instance-b BUCKET_LAYOUT=v2 \
  uvicorn app:app --app-dir sample_instance --port 8002

# 终端 3：核验页
INSTANCES="instance-a:http://127.0.0.1:8001,instance-b:http://127.0.0.1:8002" \
  uvicorn web.app:app --port 8080
```

## 测试

```bash
python -m unittest discover -s tests -v
```

- `test_evaluation.py`：跨桶上下界、桶边界精确值、两实例聚合、
  重启/抓取失败/零流量/换桶保护、换门槛离线复算；
- `test_promparser.py`：乱序桶、零观测 Histogram、缺桶报错；
- `test_e2e.py`：拉起两个真实 uvicorn 实例，覆盖正常判定、跨桶
  inconclusive、换门槛试算不回源、抓取超时、500、重启换桶后恢复，以及
  批量发单调用数 < 条数、批次中途进度可见、幂等重提、应答丢失补查、
  重启后结果未知、单条 /work 保留。

## 设计取舍与限制

- 轮次保存在内存（上限 100 轮），核验页重启后历史丢失；生产化需换持久存储；
- 抓取器与页面为单用户设计，状态为进程内单例，未做鉴权与多租户；
- 模拟的是「同一实例进程重启」语义（计数器清零/可换桶），不模拟
  实例地址漂移；服务发现需在部署层解决；
- 抓取失败的实例不推进基线，下一次成功抓取的窗口自动覆盖失败期间；
- 样例实例用单 worker uvicorn 运行，故障与计数器语义依赖进程内状态。
