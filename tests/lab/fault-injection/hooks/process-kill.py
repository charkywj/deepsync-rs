#!/usr/bin/env python3
"""事件触发强杀 hook:被观察目录中任一文件达到阈值后,对匹配进程发 SIGKILL。

args:
  pid_patterns:  [str]  对 /proc/<pid>/cmdline 做子串匹配;总是排除自身与引擎进程
  watch_dir:     str    被观察目录(递归扫描)
  watch_min_bytes: int  任一文件大小达到该值即触发
  final_names:   [str]  触发时应不存在的最终文件名(记入 measurements 证据)
  poll_ms:       int    轮询间隔,默认 200
  timeout_s:     num    总超时,默认 300

写 $FI_EVIDENCE_DIR/measurements.json(存在则合并):
  killed_pids / trigger_file / trigger_size / watch_snapshot / final_existed_at_kill / detection_ms
退出码:0 成功强杀;1 进程先于触发消失、超时或参数错误。
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import time
from pathlib import Path


def matching_pids(patterns, exclude_pids):
    found = []
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        pid = int(entry.name)
        if pid in exclude_pids:
            continue
        try:
            cmdline = (entry / "cmdline").read_bytes().replace(b"\x00", b" ").decode("utf-8", errors="replace")
        except OSError:
            continue
        if "process-kill.py" in cmdline or "run-fault-case.py" in cmdline:
            continue
        if any(pattern in cmdline for pattern in patterns):
            found.append(pid)
    return sorted(found)


def watch_snapshot(watch_dir: Path):
    snapshot = []
    if watch_dir.is_dir():
        for path in sorted(watch_dir.rglob("*")):
            if path.is_file():
                try:
                    snapshot.append({"path": str(path.relative_to(watch_dir)), "size": path.stat().st_size})
                except OSError:
                    continue
    return snapshot


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--args", required=True)
    args = parser.parse_args().args
    spec = json.loads(args)
    patterns = list(spec["pid_patterns"])
    watch_dir = Path(spec["watch_dir"])
    min_bytes = int(spec["watch_min_bytes"])
    final_names = list(spec.get("final_names", []))
    poll = max(0.05, float(spec.get("poll_ms", 200)) / 1000.0)
    timeout = float(spec.get("timeout_s", 300))
    if not patterns:
        print("pid_patterns 为空", file=sys.stderr)
        return 1
    started = time.monotonic()
    deadline = started + timeout
    excluded = {os.getpid(), os.getppid()}
    while time.monotonic() < deadline:
        pids = matching_pids(patterns, excluded)
        if not pids:
            print(f"目标进程在触发前已全部消失(patterns={patterns})", file=sys.stderr)
            return 1
        trigger = None
        if watch_dir.is_dir():
            for path in watch_dir.rglob("*"):
                if path.is_file():
                    try:
                        size = path.stat().st_size
                    except OSError:
                        continue
                    if size >= min_bytes and (trigger is None or size > trigger[1]):
                        trigger = (str(path.relative_to(watch_dir)), size)
        if trigger is not None:
            snapshot = watch_snapshot(watch_dir)
            final_existed = {name: (watch_dir / name).exists() for name in final_names}
            for pid in pids:
                try:
                    os.kill(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            gone_deadline = time.monotonic() + 10
            while time.monotonic() < gone_deadline:
                if not matching_pids(patterns, excluded):
                    break
                time.sleep(0.1)
            evidence = Path(os.environ.get("FI_EVIDENCE_DIR", "."))
            measurements_path = evidence / "measurements.json"
            measurements = {}
            if measurements_path.is_file():
                try:
                    measurements = json.loads(measurements_path.read_text(encoding="utf-8"))
                except json.JSONDecodeError:
                    measurements = {}
            measurements.update({
                "killed_pids": pids,
                "trigger_file": trigger[0],
                "trigger_size": trigger[1],
                "watch_snapshot": snapshot,
                "final_existed_at_kill": final_existed,
                "detection_ms": int((time.monotonic() - started) * 1000),
            })
            evidence.mkdir(parents=True, exist_ok=True)
            measurements_path.write_text(json.dumps(measurements, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
            print(f"triggered: {trigger[0]}={trigger[1]} bytes >= {min_bytes}; killed={pids}; detection_ms={measurements['detection_ms']}")
            return 0
        time.sleep(poll)
    print(f"超时 {timeout}s 内未观察到 >= {min_bytes} 字节的文件", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
