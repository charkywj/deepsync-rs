#!/usr/bin/env python3
"""校验断点续迁收敛:目标目录无续传残留 + round2 sender 日志无错误。

语义依据(权威):tests/remote_process_e2e.rs::test_remote_process_e2e_resume_after_sender_kill
只断言"中断后重跑最终与源完全一致"(收敛),不断言 round2 传输字节数/前缀复用;
实测(20261225T030759Z)round1 被杀时无任何文件完成提交,round2 全量重传仍收敛,
因此"部分前缀复用"不是产品保证,本 hook 不做字节级断言,只校验收敛证据链。

args:
  target_dir:    str  必填,迁移目标目录;递归扫描续传残留文件
  sender_log:    str  可选,round2 sender 日志;不得含 "Error:" 行
  orphan_suffix: str  可选,续传临时文件后缀(默认 .deepsync-part,见
                     crates/app/src/byte_resume.rs:22 PART_SUFFIX)
退出码:0 通过;1 失败。
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--args", required=True)
    spec = json.loads(parser.parse_args().args)
    target_dir = Path(spec["target_dir"])
    sender_log = Path(spec["sender_log"]) if spec.get("sender_log") else None
    orphan_suffix = spec.get("orphan_suffix", ".deepsync-part")

    problems: list[str] = []
    detail: list[str] = []

    if not target_dir.is_dir():
        print(f"FAIL: 目标目录不存在: {target_dir}", file=sys.stderr)
        return 1

    orphans = sorted(
        str(p) for p in target_dir.rglob("*")
        if p.is_file() and p.name.endswith(orphan_suffix)
    )
    detail.append(f"target={target_dir} 残留{orphan_suffix}={len(orphans)}")
    if orphans:
        problems.append("续传残留未清理: " + ", ".join(orphans[:5]))

    if sender_log is not None:
        if not sender_log.is_file():
            problems.append(f"round2 sender 日志不存在: {sender_log}")
        else:
            text = sender_log.read_text(encoding="utf-8", errors="replace")
            error_lines = [ln for ln in text.splitlines() if "Error:" in ln]
            detail.append(f"sender_log Error: 行={len(error_lines)}")
            if error_lines:
                problems.append("round2 sender 报错: " + error_lines[0][:160])

    if problems:
        print("FAIL: " + "; ".join(problems), file=sys.stderr)
        print("证据: " + "; ".join(detail), file=sys.stderr)
        return 1
    print("OK " + "; ".join(detail))
    return 0


if __name__ == "__main__":
    sys.exit(main())
