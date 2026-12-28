#!/usr/bin/env python3
"""校验 sender 日志表明"有界故障退出"而非正常完成/启动错误。

args:
  sender_log: str        第 1 轮 sender 日志(必填)
  budget_detect_s: num   检测预算秒数，缺少注入或检测时间时失败
  transport_log: str     Sender 传输层日志，标准错误无时间戳时使用
  error_patterns: [str]  覆盖默认错误签名(正则,逐行 search)
退出码:0 通过;1 失败。
默认错误签名来自 deepsync 二进制传输层故障变体(strings 探测):
  QuicClosed|SendFailed|SendTimeout|RecvFailed|IoChannelClosed|SetupTimeout|
  StreamSetupFailed|timed out|connection closed/failed/reset|transport error
注意:刻意不用裸 "error/failed" 宽匹配——ProgressReport 含 error_count 字段名,
正常进度日志也会命中,造成假阳性。
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

DEFAULT_PATTERNS = [
    r"QuicClosed", r"SendFailed", r"SendTimeout", r"RecvFailed", r"IoChannelClosed",
    r"SetupTimeout", r"StreamSetupFailed", r"CreditAccountingOverflow",
    r"timed out", r"connection closed", r"connection failed", r"connection reset",
    r"transport error", r"Connection refused",
]
SUCCESS_MARKERS = [
    r"sync (completed|finished) successfully",
    r"migration (completed|finished) successfully",
]
TIMESTAMP_FORMATS = [
    "%Y-%m-%dT%H:%M:%S.%fZ", "%Y-%m-%dT%H:%M:%SZ",
    "%Y-%m-%dT%H:%M:%S.%f%z", "%Y-%m-%dT%H:%M:%S%z",
    "%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S",
]
TIMESTAMP_RE = re.compile(
    r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?"
)


def parse_timestamp(text: str):
    match = TIMESTAMP_RE.search(text)
    if not match:
        return None
    candidate = match.group(0)
    for fmt in TIMESTAMP_FORMATS:
        try:
            parsed = datetime.strptime(candidate, fmt)
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return parsed
        except ValueError:
            continue
    return None


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--args", required=True)
    spec = json.loads(parser.parse_args().args)
    log_path = Path(spec["sender_log"])
    budget = float(spec.get("budget_detect_s", 30))
    patterns = [re.compile(p) for p in spec.get("error_patterns", DEFAULT_PATTERNS)]

    if not log_path.is_file():
        print(f"sender 日志不存在: {log_path}", file=sys.stderr)
        return 1
    lines = log_path.read_text(encoding="utf-8", errors="replace").splitlines()
    if not any(line.strip() for line in lines):
        print("sender 日志为空", file=sys.stderr)
        return 1

    for marker in SUCCESS_MARKERS:
        if any(re.search(marker, line, re.IGNORECASE) for line in lines):
            print(f"日志出现正常完成标记 /{marker}/,与'故障有界退出'矛盾", file=sys.stderr)
            return 1

    first_error_line = None
    matched = []
    for index, line in enumerate(lines):
        for pattern in patterns:
            if pattern.search(line):
                matched.append(index + 1)
                if first_error_line is None:
                    first_error_line = (index + 1, line)
                break
    if first_error_line is None:
        print(f"日志中未找到任何故障签名(共 {len(lines)} 行)", file=sys.stderr)
        for line in lines[-5:]:
            print(f"  tail: {line.strip()[:160]}", file=sys.stderr)
        return 1

    detail_bits = [f"故障签名命中 {len(matched)} 行,首条 L{first_error_line[0]}: {first_error_line[1][:160]}"]

    inject_epoch = None
    measurements_path = Path(os.environ.get("FI_EVIDENCE_DIR", ".")) / "measurements.json"
    if measurements_path.is_file():
        try:
            measurements = json.loads(measurements_path.read_text(encoding="utf-8"))
            inject_epoch = measurements.get("inject_epoch")
        except json.JSONDecodeError:
            pass
    error_ts = parse_timestamp(first_error_line[1])
    if error_ts is None and spec.get("transport_log"):
        with Path(spec["transport_log"]).open(errors="replace") as transport:
            for line in transport:
                if "transport::quic" in line and re.search(
                        r"connection lost|connection closed|timed out", line, re.I):
                    error_ts = parse_timestamp(line)
                    if error_ts:
                        break
    if inject_epoch is None or error_ts is None:
        print("缺少注入或检测时间", file=sys.stderr)
        return 1
    detect_s = error_ts.timestamp() - float(inject_epoch)
    detail_bits.append(f"detect={detect_s:.6f}s")
    if not 0 <= detect_s <= budget:
        print(f"检测耗时 {detect_s:.6f}s 不在预算内", file=sys.stderr)
        return 1
    measurements["detection_ms"] = round(detect_s * 1000, 3)
    measurements_path.write_text(json.dumps(measurements, indent=2))

    print("OK " + "; ".join(detail_bits))
    return 0


if __name__ == "__main__":
    sys.exit(main())
