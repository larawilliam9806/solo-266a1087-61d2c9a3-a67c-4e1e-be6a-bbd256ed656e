"""最小化 Prometheus 文本 exposition 格式解析器（仅依赖标准库）。

只解析本项目需要的 Histogram 族：

    # HELP http_request_duration_seconds ...
    # TYPE http_request_duration_seconds histogram
    http_request_duration_seconds_bucket{le="0.05",...} 12
    ...
    http_request_duration_seconds_bucket{le="+Inf"} 34
    http_request_duration_seconds_sum ...
    http_request_duration_seconds_count 34

返回 :class:`HistogramSnapshot`。刻意不引入 prometheus_client 依赖，
网页端只做文本解析，不依赖客户端库的数据模型。
"""

from __future__ import annotations

from typing import Optional

from .evaluation import HistogramSnapshot


class MetricsParseError(ValueError):
    pass


def _split_metric_line(line: str) -> tuple[str, str]:
    # 标签内不含空格（本项目实例标签简单），按最后一个空白切分 name{labels} 与 value
    try:
        head, value_str = line.rsplit(None, 1)
    except ValueError as exc:
        raise MetricsParseError(f"无法解析指标行: {line!r}") from exc
    return head, value_str


def _extract_label(head: str, label: str) -> Optional[str]:
    needle = f'{label}="'
    start = head.find(needle)
    if start < 0:
        return None
    start += len(needle)
    end = head.find('"', start)
    if end < 0:
        raise MetricsParseError(f"标签 {label} 未闭合: {head!r}")
    return head[start:end]


def parse_histogram(text: str, metric_name: str) -> HistogramSnapshot:
    """从 exposition 文本中提取指定名称的 histogram。"""
    bucket_prefix = f"{metric_name}_bucket"
    count_name = f"{metric_name}_count"

    finite_bounds: list[float] = []
    finite_counts: list[int] = []
    inf_count: Optional[int] = None
    sample_count: Optional[int] = None
    seen_type = False

    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            if line.startswith(f"# TYPE {metric_name} histogram"):
                seen_type = True
            continue

        head, value_str = _split_metric_line(line)
        name = head.split("{", 1)[0]

        if name == bucket_prefix:
            le = _extract_label(head, "le")
            if le is None:
                raise MetricsParseError(f"{bucket_prefix} 缺少 le 标签")
            value = int(float(value_str))  # 累计值理论上是整数，容忍 1e+00 写法
            if le == "+Inf":
                inf_count = value
            else:
                finite_bounds.append(float(le))
                finite_counts.append(value)
        elif name == count_name:
            sample_count = int(float(value_str))

    if not seen_type:
        raise MetricsParseError(f"文本中找不到 histogram 类型的指标 {metric_name}")

    # exposition 顺序不保证，按边界排序后同步重排计数
    order = sorted(range(len(finite_bounds)), key=lambda i: finite_bounds[i])
    bounds = tuple(finite_bounds[i] for i in order)
    counts = [finite_counts[i] for i in order]

    # 带标签且零观测的 Histogram 只会输出 HELP/TYPE 行，没有任何桶
    # （prometheus_client 的实际行为）。此时样本数为 0，返回空快照；
    # 窗口判定会因没有新增请求而给出证据不足。
    if inf_count is None:
        if not finite_bounds and sample_count is None:
            return HistogramSnapshot(
                metric_name=metric_name,
                upper_bounds=(),
                cumulative=(0,),
                sample_count=0,
            )
        raise MetricsParseError(f"指标 {metric_name} 缺少 +Inf 桶")
    if sample_count is None:
        sample_count = inf_count

    cumulative = tuple(counts + [inf_count])
    return HistogramSnapshot(
        metric_name=metric_name,
        upper_bounds=bounds,
        cumulative=cumulative,
        sample_count=sample_count,
    )
