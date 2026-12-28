#!/usr/bin/env python3
"""D3 断点续迁窗口数据集:1 个 6MiB 大文件 + 5 个小文件,确定性内容 + SHA-256 清单。

大文件配合 `--qos 64KiB/s --block-size 64KiB` 制造宽中断窗口(手法同
tests/remote_process_e2e.rs 的 resume e2e):1s 最多传约 128KiB,远不足以传完。

子命令:build --out DIR [--force] / verify --dir DIR / count --dir DIR
退出码:0 成功;1 校验不一致;2 参数或结构错误。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path
from typing import Dict

DATASET = "D3"
SCHEMA_VERSION = 1
LARGE_BYTES = 6 * 1024 * 1024
SMALL_NAMES = [f"small-{index:03d}" for index in range(5)]


def file_size(relative: str) -> int:
    if relative == "large-6m.bin":
        return LARGE_BYTES
    digest = hashlib.sha256(relative.encode("utf-8")).digest()
    return 256 + (int.from_bytes(digest[:2], "big") % 8) * 64


def file_content(relative: str, size: int) -> bytes:
    out = bytearray()
    base = relative.encode("utf-8")
    counter = 0
    while len(out) < size:
        out.extend(hashlib.sha256(base + counter.to_bytes(8, "big")).digest())
        counter += 1
    return bytes(out[:size])


def plan_files() -> Dict[str, None]:
    files = {"large-6m.bin": None}
    for name in SMALL_NAMES:
        files[name] = None
    return files


def manifest_path(out: Path) -> Path:
    return out / "manifest.json"


def build(out: Path, force: bool) -> int:
    source = out / "source"
    if manifest_path(out).is_file():
        code = verify(out)
        if code == 0 and not force:
            print(f"already built and verified: {out}")
            return 0
        if code != 0 and not force:
            print(f"existing dataset failed verification; rerun with --force to rebuild: {out}", file=sys.stderr)
            return code
    files = plan_files()
    entries: Dict[str, Dict[str, object]] = {}
    if source.exists():
        for child in sorted(source.rglob("*"), reverse=True):
            if child.is_dir():
                child.rmdir()
            else:
                child.unlink()
    source.mkdir(parents=True, exist_ok=True)
    for relative in sorted(files):
        size = file_size(relative)
        payload = file_content(relative, size)
        (source / relative).write_bytes(payload)
        entries[relative] = {"size": size, "sha256": hashlib.sha256(payload).hexdigest()}
    manifest = {
        "schema_version": SCHEMA_VERSION,
        "dataset": DATASET,
        "source_root": "source",
        "totals": {"entries": len(entries), "dirs": 0, "files": len(entries)},
        "dirs": [],
        "files": entries,
    }
    manifest_path(out).write_text(json.dumps(manifest, ensure_ascii=False, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    print(f"built {out}: files={len(entries)} large_bytes={LARGE_BYTES}")
    return 0


def verify(out: Path) -> int:
    source = out / "source"
    manifest_file = manifest_path(out)
    if not manifest_file.is_file() or not source.is_dir():
        print(f"missing dataset under {out}", file=sys.stderr)
        return 2
    manifest = json.loads(manifest_file.read_text(encoding="utf-8"))
    expected_files = manifest["files"]
    problems = []
    actual_files = {str(p.relative_to(source)) for p in source.rglob("*") if p.is_file()}
    if actual_files != set(expected_files):
        problems.append(f"file set mismatch: missing={sorted(set(expected_files) - actual_files)} extra={sorted(actual_files - set(expected_files))}")
    for relative, meta in sorted(expected_files.items()):
        if relative not in actual_files:
            continue
        target = source / relative
        size = target.stat().st_size
        digest = hashlib.sha256(target.read_bytes()).hexdigest()
        if size != meta["size"] or digest != meta["sha256"]:
            problems.append(f"content mismatch: {relative} size={size}/{meta['size']} sha={digest[:12]}/{str(meta['sha256'])[:12]}")
        if len(problems) >= 10:
            problems.append("... truncated")
            break
    if problems:
        print(f"D3 verification FAILED under {out}:", file=sys.stderr)
        for problem in problems:
            print(f"  - {problem}", file=sys.stderr)
        return 1
    print(f"OK files={len(expected_files)} large_bytes={LARGE_BYTES}")
    return 0


def count(out: Path) -> int:
    manifest_file = manifest_path(out)
    if not manifest_file.is_file():
        print(f"missing manifest under {out}", file=sys.stderr)
        return 2
    totals = json.loads(manifest_file.read_text(encoding="utf-8"))["totals"]
    print(f"entries={totals['entries']} dirs={totals['dirs']} files={totals['files']}")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    build_parser = sub.add_parser("build")
    build_parser.add_argument("--out", required=True, type=Path)
    build_parser.add_argument("--force", action="store_true")
    verify_parser = sub.add_parser("verify")
    verify_parser.add_argument("--dir", required=True, type=Path)
    count_parser = sub.add_parser("count")
    count_parser.add_argument("--dir", required=True, type=Path)
    args = parser.parse_args()
    if args.command == "build":
        return build(args.out, args.force)
    if args.command == "verify":
        return verify(args.dir)
    return count(args.dir)


if __name__ == "__main__":
    sys.exit(main())
