#!/usr/bin/env python3
"""目标字节校验:args {source_dir, target_dir}。

遍历两棵树,比对相对路径集合与每个文件的 SHA-256;空目录差异忽略(数据集不含空目录)。
exit 0 完全一致;1 不一致(打印前 10 条差异)。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path


def digest(path: Path) -> str:
    hasher = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--args", required=True)
    spec = json.loads(parser.parse_args().args)
    source = Path(spec["source_dir"])
    target = Path(spec["target_dir"])
    if not source.is_dir() or not target.is_dir():
        print(f"目录不存在: {source} -> {target}", file=sys.stderr)
        return 1
    source_files = {str(p.relative_to(source)): p for p in source.rglob("*") if p.is_file()}
    target_files = {str(p.relative_to(target)): p for p in target.rglob("*") if p.is_file()}
    problems = []
    for relative in sorted(set(source_files) - set(target_files)):
        problems.append(f"target missing: {relative}")
    for relative in sorted(set(target_files) - set(source_files)):
        problems.append(f"target extra: {relative}")
    total_bytes = 0
    for relative in sorted(set(source_files) & set(target_files)):
        source_size = source_files[relative].stat().st_size
        total_bytes += source_size
        if source_files[relative].stat().st_size != target_files[relative].stat().st_size:
            problems.append(f"size mismatch: {relative}")
            continue
        if digest(source_files[relative]) != digest(target_files[relative]):
            problems.append(f"sha256 mismatch: {relative}")
        if len(problems) >= 10:
            problems.append("... truncated")
            break
    if problems:
        print("target bytes verification FAILED:", file=sys.stderr)
        for problem in problems:
            print(f"  - {problem}", file=sys.stderr)
        return 1
    print(f"OK files={len(source_files)} bytes={total_bytes}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
