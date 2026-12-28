#!/usr/bin/env python3
"""lo 端口级网络分区 hook:HTB 根 qdisc + netem 丢包子类 + u32 目的端口过滤器。

机制(已在 lo 上原型验证,iproute2-6.14):
  tc qdisc add dev lo root handle 1: htb default 999
  tc class add dev lo parent 1: classid 1:1 htb rate <rate>
  tc class add dev lo parent 1: classid 1:999 htb rate <rate>
  tc qdisc add dev lo parent 1:1 handle 20: netem loss <percent>%
  tc filter add dev lo parent 1: protocol ip u32 match ip dport <port> 0xffff classid 1:1
只丢"发往测试端口"的 UDP(= 分区 sender→receiver 方向);其余 lo 流量走默认类 999,
不受影响。QUIC 单向黑洞即可让 sender 在 PTO/空闲超时时有界报错退出(检测方向即被测方向)。
lo root qdisc 已被其他程序占用时拒绝注入(不覆盖共享环境状态)。

args(action=loss):
  port: int                 QUIC 测试端口(u32 dport 匹配目标)
  percent: int              丢包百分比,默认 100
  duration: "30s"           持续时长(hold 期间若 sender 进程消失则提前撤销)
  dest_dir: str             触发观测目录(递归;staging/最终文件均计入)
  source_dir: str           源目录(取最大文件 size 为阈值基准)
  trigger: {min_pct, max_pct}  进度窗口:min_pct 达到即注入,超 max_pct 记警告仍注入
  trigger_timeout_s: 300    等待触发的上限
  poll_ms: 200              轮询间隔
  sender_patterns: [str]    /proc cmdline 子串;用于 hold 期间检测 sender 提前退出
args(action=clear):
  port: int                 仅用于指纹核对与日志
退出码:0 成功/已清理;1 环境不满足或注入失败(失败时尽力回滚)。
写 $FI_EVIDENCE_DIR/measurements.json(存在则合并):
  injection_target / injection_method / trigger_staged_bytes / trigger_threshold_bytes /
  trigger_wait_ms / inject_epoch / hold_s / percent / port / sender_gone_after_ms /
  trigger_window_overshoot
"""

from __future__ import annotations

import argparse
import json
import math
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

DEV = "lo"
HANDLE = "1:"
LOSS_CLASS = "1:1"
DEFAULT_CLASS = "1:999"
LEAF_HANDLE = "20:"


def run_tc(*args: str) -> tuple[int, str]:
    completed = subprocess.run(["tc", *args], capture_output=True, text=True, timeout=30)
    return completed.returncode, (completed.stdout + completed.stderr).strip()


def lo_root_state() -> str:
    rc, out = run_tc("qdisc", "show", "dev", DEV)
    if rc != 0:
        raise RuntimeError(f"tc qdisc show 失败: {out}")
    return out


def max_file_size(root: Path) -> int:
    largest = 0
    for path in root.rglob("*"):
        if path.is_file():
            try:
                largest = max(largest, path.stat().st_size)
            except OSError:
                continue
    return largest


def max_dest_file_size(dest_dir: Path) -> int:
    largest = 0
    if not dest_dir.is_dir():
        return 0
    for path in dest_dir.rglob("*"):
        if path.is_file():
            try:
                largest = max(largest, path.stat().st_size)
            except OSError:
                continue
    return largest


def sender_alive(patterns: list[str]) -> bool:
    excluded = {os.getpid(), os.getppid()}
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        pid = int(entry.name)
        if pid in excluded:
            continue
        try:
            cmdline = (entry / "cmdline").read_bytes().replace(b"\x00", b" ").decode("utf-8", errors="replace")
        except OSError:
            continue
        if "netns-netem.py" in cmdline or "run-fault-case.py" in cmdline:
            continue
        if any(pattern in cmdline for pattern in patterns):
            return True
    return False


def merge_measurements(update: dict) -> None:
    evidence = Path(os.environ.get("FI_EVIDENCE_DIR", "."))
    evidence.mkdir(parents=True, exist_ok=True)
    path = evidence / "measurements.json"
    measurements: dict = {}
    if path.is_file():
        try:
            measurements = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            measurements = {}
    measurements.update(update)
    path.write_text(json.dumps(measurements, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")


def parse_duration(text: str) -> float:
    text = str(text).strip()
    if text.endswith("ms"):
        return float(text[:-2]) / 1000.0
    if text.endswith("s"):
        return float(text[:-1])
    if text.endswith("m"):
        return float(text[:-1]) * 60.0
    return float(text)


def apply_partition(port: int, percent: int) -> list[str]:
    commands = [
        ("qdisc", "add", "dev", DEV, "root", "handle", HANDLE, "htb", "default", DEFAULT_CLASS.split(":")[1]),
        ("class", "add", "dev", DEV, "parent", HANDLE, "classid", LOSS_CLASS, "htb", "rate", "1000mbit"),
        ("class", "add", "dev", DEV, "parent", HANDLE, "classid", DEFAULT_CLASS, "htb", "rate", "1000mbit"),
        ("qdisc", "add", "dev", DEV, "parent", LOSS_CLASS, "handle", LEAF_HANDLE, "netem", "loss", f"{percent}%"),
        ("filter", "add", "dev", DEV, "parent", HANDLE, "protocol", "ip", "u32",
         "match", "ip", "dport", str(port), "0xffff", "classid", LOSS_CLASS),
    ]
    applied: list[str] = []
    for index, command in enumerate(commands):
        rc, out = run_tc(*command)
        if rc != 0:
            # 失败回滚:删除已挂的 root,避免留半成品状态
            if applied:
                run_tc("qdisc", "del", "dev", DEV, "root")
            raise RuntimeError(f"tc {' '.join(command)} 失败(rc={rc}): {out}")
        applied.append(command[0])
    return applied


def is_ours(root_state: str) -> bool:
    return f"htb {HANDLE}" in root_state


def do_clear(port: int) -> int:
    state = lo_root_state()
    if "noqueue" in state or not state.strip():
        print(f"clear: lo 无 qdisc(noqueue),已是干净状态;port={port}")
        merge_measurements({"cleared": True, "clear_note": "already-clean"})
        return 0
    if not is_ours(state):
        print(f"clear: lo root 非本 hook 所挂,拒绝删除共享状态:\n{state}", file=sys.stderr)
        return 1
    rc, out = run_tc("qdisc", "del", "dev", DEV, "root")
    if rc != 0:
        print(f"clear: tc qdisc del 失败: {out}", file=sys.stderr)
        return 1
    after = lo_root_state()
    print(f"clear: 已撤销分区规则;port={port};清理后 lo: {after.splitlines()[0] if after else 'noqueue'}")
    merge_measurements({"cleared": True, "cleared_epoch": time.time()})
    return 0


def do_loss(spec: dict) -> int:
    port = int(spec["port"])
    percent = int(spec.get("percent", 100))
    duration = parse_duration(spec.get("duration", "30s"))
    dest_dir = Path(spec["dest_dir"])
    source_dir = Path(spec["source_dir"])
    trigger = spec.get("trigger") or {}
    min_pct = float(trigger.get("min_pct", 40))
    max_pct = float(trigger.get("max_pct", 70))
    trigger_timeout = float(spec.get("trigger_timeout_s", 300))
    poll = max(0.05, float(spec.get("poll_ms", 200)) / 1000.0)
    patterns = [str(p) for p in spec.get("sender_patterns", [])]

    if os.geteuid() != 0:
        print("需要 root/CAP_NET_ADMIN 才能操作 tc qdisc", file=sys.stderr)
        return 1
    if shutil.which("tc") is None:
        print("缺少 tc(iproute2)", file=sys.stderr)
        return 1
    state = lo_root_state()
    if "noqueue" not in state:
        print(f"lo root qdisc 已被占用,拒绝覆盖共享环境状态:\n{state}", file=sys.stderr)
        return 1
    if not source_dir.is_dir():
        print(f"source_dir 不存在: {source_dir}", file=sys.stderr)
        return 1
    largest_source = max_file_size(source_dir)
    if largest_source <= 0:
        print(f"source_dir 内无文件: {source_dir}", file=sys.stderr)
        return 1
    threshold = math.ceil(largest_source * min_pct / 100.0)

    started = time.monotonic()
    deadline = started + trigger_timeout
    overshoot = False
    trigger_size = 0
    while time.monotonic() < deadline:
        trigger_size = max_dest_file_size(dest_dir)
        if trigger_size >= threshold:
            if trigger_size > math.ceil(largest_source * max_pct / 100.0):
                overshoot = True
            break
        time.sleep(poll)
    else:
        print(f"等待触发超时 {trigger_timeout}s:dest 最大文件 {trigger_size} < 阈值 {threshold}", file=sys.stderr)
        return 1
    trigger_wait_ms = int((time.monotonic() - started) * 1000)
    print(f"触发: dest 最大文件 {trigger_size} >= 阈值 {threshold}"
          f"({min_pct}% x 源最大文件 {largest_source});等待 {trigger_wait_ms}ms"
          +(";警告:已超出 max_pct 窗口才观察到" if overshoot else ""))

    try:
        apply_partition(port, percent)
    except RuntimeError as exc:
        print(f"注入失败: {exc}", file=sys.stderr)
        return 1
    inject_epoch = time.time()
    print(f"已注入: lo {DEV} HTB {HANDLE} + netem loss {percent}% (class {LOSS_CLASS})"
          f" + u32 dport {port};hold {duration}s")

    gone_after_ms = None
    # 保持分区直到 sender 退出(事件驱动);无 sender 模式时保持 duration;
    # 上限 max(duration, max_hold_s),避免无限期占用 lo 规则。
    max_hold = max(duration, float(spec.get("max_hold_s", 150)))
    hold_start = time.monotonic()
    while True:
        elapsed = time.monotonic() - hold_start
        if patterns:
            if not sender_alive(patterns):
                gone_after_ms = int(elapsed * 1000)
                print(f"sender 进程已消失(注入后 {gone_after_ms}ms),撤销分区")
                break
        elif elapsed >= duration:
            break
        if elapsed >= max_hold:
            print(f"保持分区已达上限 {max_hold:.0f}s,sender 仍未退出,撤销分区(用例将如实失败)")
            break
        time.sleep(min(poll, 0.5))
    hold_actual_s = time.monotonic() - hold_start

    rc, out = run_tc("qdisc", "del", "dev", DEV, "root")
    if rc != 0:
        print(f"撤销失败(需人工清理 lo): {out}", file=sys.stderr)
        merge_measurements({"injection_leftover": True})
        return 1
    print(f"已撤销分区规则;lo 恢复: {out.splitlines()[0] if out else 'noqueue'}")

    merge_measurements({
        "injection_target": f"{DEV} u32 dport={port} (HTB class {LOSS_CLASS} netem leaf)",
        "injection_method": f"tc netem loss {percent}% via HTB+u32 dport filter on {DEV}",
        "trigger_staged_bytes": trigger_size,
        "trigger_threshold_bytes": threshold,
        "trigger_wait_ms": trigger_wait_ms,
        "trigger_window_overshoot": overshoot,
        "inject_epoch": inject_epoch,
        "hold_s": hold_actual_s,
        "hold_config_s": duration,
        "max_hold_s": max_hold,
        "percent": percent,
        "port": port,
        "sender_gone_after_ms": gone_after_ms,
    })
    return 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--args", required=True)
    spec = json.loads(parser.parse_args().args)
    action = spec.get("action")
    if action == "clear":
        return do_clear(int(spec.get("port", 0)))
    if action == "loss":
        return do_loss(spec)
    print(f"未知 action: {action!r}(应为 loss/clear)", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
