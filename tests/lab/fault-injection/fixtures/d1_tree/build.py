#!/usr/bin/env python3
"""D1 固定数据集构建器:1000 条目确定性目录树 + SHA-256 清单。

结构(与 scan_resume.rs 的 1000 条目规模对齐):
  30 个目录 dir000..dir029;dir000..dir019 各 27 个文件,dir020..dir029 各 26 个;
  根级 root-file000..root-file169 共 170 个文件。合计 30 目录 + 970 文件 = 1000 条目。

内容按相对路径的 SHA-256 扩展生成,跨机器、跨 Python 版本确定,不依赖 RNG。
清单写在树外(<out>/manifest.json),避免污染条目计数。

子命令:
  build  --out DIR [--force]   幂等构建;已有清单先 verify,通过则跳过
  verify --dir DIR             重算全部 size/sha256 并比对清单
  count  --dir DIR             打印条目总数

退出码:0 成功;1 校验不一致;2 参数或结构错误。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path
from typing import Dict, List, Tuple

DATASET = "D1"
SCHEMA_VERSION = 1


def file_size(relative: str) -> int:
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


def plan() -> Tuple[List[str], Dict[str, None]]:
    directories = [f"dir{index:03d}" for index in range(30)]
    files: Dict[str, None] = {}
    for index, name in enumerate(directories):
        count = 27 if index < 20 else 26
        for number in range(count):
            files[f"{name}/file{number:02d}"] = None
    for number in range(170):
        files[f"root-file{number:03d}"] = None
    return directories, files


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
    directories, files = plan()
    entries: Dict[str, Dict[str, object]] = {}
    if source.exists():
        for child in sorted(source.rglob("*"), reverse=True):
            if child.is_dir():
                child.rmdir()
            else:
                child.unlink()
    source.mkdir(parents=True, exist_ok=True)
    for name in directories:
        (source / name).mkdir()
    for relative in sorted(files):
        size = file_size(relative)
        target = source / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        payload = file_content(relative, size)
        target.write_bytes(payload)
        entries[relative] = {"size": size, "sha256": hashlib.sha256(payload).hexdigest()}
    manifest = {
        "schema_version": SCHEMA_VERSION,
        "dataset": DATASET,
        "source_root": "source",
        "totals": {
            "entries": len(directories) + len(entries),
            "dirs": len(directories),
            "files": len(entries),
        },
        "dirs": directories,
        "files": entries,
    }
    manifest_path(out).write_text(json.dumps(manifest, ensure_ascii=False, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    print(f"built {out}: entries={manifest['totals']['entries']} dirs={manifest['totals']['dirs']} files={manifest['totals']['files']}")
    return 0


def verify(out: Path) -> int:
    source = out / "source"
    manifest_file = manifest_path(out)
    if not manifest_file.is_file() or not source.is_dir():
        print(f"missing dataset under {out}", file=sys.stderr)
        return 2
    manifest = json.loads(manifest_file.read_text(encoding="utf-8"))
    problems: List[str] = []
    expected_dirs = set(manifest["dirs"])
    actual_dirs = {p.name for p in source.iterdir() if p.is_dir()}
    if actual_dirs != expected_dirs:
        problems.append(f"dir set mismatch: missing={sorted(expected_dirs - actual_dirs)[:5]} extra={sorted(actual_dirs - expected_dirs)[:5]}")
    expected_files = manifest["files"]
    actual_files = {str(p.relative_to(source)) for p in source.rglob("*") if p.is_file()}
    if actual_files != set(expected_files):
        problems.append(
            f"file set mismatch: missing={sorted(set(expected_files) - actual_files)[:5]} extra={sorted(actual_files - set(expected_files))[:5]}"
        )
    checked = 0
    for relative, meta in sorted(expected_files.items()):
        if relative not in actual_files:
            continue
        target = source / relative
        size = target.stat().st_size
        digest = hashlib.sha256(target.read_bytes()).hexdigest()
        if size != meta["size"] or digest != meta["sha256"]:
            problems.append(f"content mismatch: {relative} size={size}/{meta['size']} sha={digest[:12]}/{str(meta['sha256'])[:12]}")
        checked += 1
        if len(problems) >= 20:
            problems.append("... truncated")
            break
    if problems:
        print(f"D1 verification FAILED under {out}:", file=sys.stderr)
        for problem in problems:
            print(f"  - {problem}", file=sys.stderr)
        return 1
    totals = manifest["totals"]
    print(
        f"OK entries={totals['entries']} dirs={totals['dirs']} files={totals['files']} verified_files={checked}"
    )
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
