#!/usr/bin/env python3
"""故障注入覆盖报告:phase×fault_layer、phase×protocol_path 矩阵与目标缺口。

用法:
  python3 coverage.py           文本矩阵
  python3 coverage.py --json    机读输出
  python3 coverage.py --strict  目标矩阵存在缺口时非零退出(供 CI 非阻塞张贴)

说明:
- 数据来源为 manifest/*.json 的 keywords;复用引擎的清单检查。
- TARGET_GRID 是设计期目标矩阵(见设计文档 §6/§7),扩关键字词表时必须同步更新。
- happy-path 协议对(run-e2e.sh / single-process-matrix 承担)不在本报告统计内,
  避免把无故障注入的兼容矩阵误读为故障覆盖。
"""

from __future__ import annotations

import argparse
import importlib
import json
import sys
import time
from collections import defaultdict
from typing import Any, Dict, List


# 设计期目标矩阵:(phase, fault_layer) 期望至少一个故障用例。
TARGET_GRID = [
    ("scan.full", "host-power"),           # FI_PWR-FSCAN_NFS3-0001
    ("scan.full", "storage-network"),      # FI_NET-FSCAN_NFS3-0001
    ("scan.full", "db-write"),
    ("scan.incremental", "storage-rpc"),   # FI_RPC-ISCAN_NFS3-0001
    ("scan.incremental", "db-write"),
    ("scan.resume", "process"),
    ("scan.resume", "storage-network"),
    ("migrate.full", "transport-quic"),
    ("migrate.full", "storage-network"),   # FI_NET-FSYNC_LOC_LOC-0001(双进程网络分区)
    ("migrate.full", "host-power"),        # FI_PWR-FSYNC_NFS3_LOC-0001(LiSA 3 节点集群随机关停一个节点)
    ("migrate.full", "db-write"),
    ("migrate.incremental", "storage-rpc"),  # FI_RPC-ISYNC_NFS3_NFS40-0001
    ("migrate.incremental", "callback-http"),
    ("migrate.resume", "process"),
    ("migrate.resume", "transport-quic"),
    ("finalize", "db-write"),
    ("cancel", "process"),
    ("takeover", "process"),
]


# Include each SMB phase and fault family even when a manifest is incomplete.
for operation in ("scan", "migrate"):
    for mode in ("full", "incremental", "resume"):
        for family in ("host-power", "storage-network", "storage-rpc"):
            target = (f"{operation}.{mode}", family)
            if target not in TARGET_GRID:
                TARGET_GRID.append(target)


def load_cases() -> List[Dict[str, Any]]:
    engine = importlib.import_module("run-fault-case")
    return [dict(case.raw, _manifest=case.source) for case in engine.load_cases()]


def as_list(value: Any) -> List[str]:
    if value is None:
        return []
    if isinstance(value, list):
        return [str(item) for item in value]
    return [str(value)]


def build_report(cases: List[Dict[str, Any]]) -> Dict[str, Any]:
    phases = sorted({str(case.get("keywords", {}).get("phase")) for case in cases})
    layers = sorted({str(case.get("keywords", {}).get("fault_layer")) for case in cases})
    phase_layer: Dict[str, Dict[str, List[str]]] = defaultdict(lambda: defaultdict(list))
    phase_path: Dict[str, Dict[str, List[str]]] = defaultdict(lambda: defaultdict(list))
    by_gate: Dict[str, int] = defaultdict(int)
    by_dataset: Dict[str, int] = defaultdict(int)
    by_verify: Dict[str, int] = defaultdict(int)
    wildcard: List[str] = []
    normal = defaultdict(list)
    by_type = defaultdict(int)
    for case in cases:
        keywords = case.get("keywords", {})
        case_id = case.get("id", "?")
        phase = str(keywords.get("phase"))
        by_type[case_id.split("_")[0]] += 1
        by_gate[str(case.get("gate"))] += 1
        for dataset in as_list(keywords.get("dataset")):
            by_dataset[dataset] += 1
        for verify in as_list(keywords.get("verify")):
            by_verify[verify] += 1
        paths = as_list(keywords.get("protocol_path"))
        if "*" in paths:
            wildcard.append(case_id)
        phase_layer[phase][str(keywords.get("fault_layer"))].append(case_id)
        if case_id.startswith("FT_"):
            normal[phase].append(case_id)
            continue
        for path in paths:
            if path != "*":
                phase_path[phase][path].append(case_id)
    covered = []
    missing = []
    for phase, layer in TARGET_GRID:
        entry = {"phase": phase, "fault_layer": layer}
        if phase_layer.get(phase, {}).get(layer):
            entry["cases"] = phase_layer[phase][layer]
            covered.append(entry)
        else:
            missing.append(entry)
    return {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "cases_total": len(cases),
        "by_type": dict(by_type),
        "normal_cases": dict(normal),
        "by_gate": dict(sorted(by_gate.items())),
        "by_dataset": dict(sorted(by_dataset.items())),
        "by_verify": dict(sorted(by_verify.items())),
        "wildcard_cases": wildcard,
        "matrix": {
            "phase_x_fault_layer": {phase: dict(sorted(row.items())) for phase, row in sorted(phase_layer.items())},
            "phase_x_protocol_path": {phase: dict(sorted(row.items())) for phase, row in sorted(phase_path.items())},
        },
        "target_grid": {"covered": covered, "missing": missing},
    }


def print_text(report: Dict[str, Any]) -> None:
    print(f"用例总数: {report['cases_total']}   门禁分布: {json.dumps(report['by_gate'], ensure_ascii=False)}")
    print(f"数据集分布: {json.dumps(report['by_dataset'], ensure_ascii=False)}")
    print(f"通配协议用例: {', '.join(report['wildcard_cases']) or '无'}")
    print()

    def render_matrix(title: str, matrix: Dict[str, Dict[str, List[str]]], columns: List[str], note: str) -> None:
        if not matrix:
            return
        print(title)
        if note:
            print(f"({note})")
        def width_of(column: str) -> int:
            cells = [",".join(row.get(column, [])) for row in matrix.values()]
            return max([len(column)] + [len(cell) for cell in cells])

        widths = {column: width_of(column) for column in columns}
        header = f"{'phase':<22}" + "".join(f"{column:<{widths[column] + 2}}" for column in columns)
        print(header)
        for phase in sorted(matrix):
            row = matrix[phase]
            line = f"{phase:<22}"
            for column in columns:
                line += f"{','.join(row.get(column, [])) or '-':<{widths[column] + 2}}"
            print(line)
        print()

    print("按类型统计", report["by_type"])
    for phase, ids in sorted(report["normal_cases"].items()):
        print(f"  [normal] {phase}: {', '.join(ids)}")
    matrix = report["matrix"]["phase_x_fault_layer"]
    layers = sorted({layer for row in matrix.values() for layer in row})
    render_matrix("phase × fault_layer(单元格为用例 ID)", matrix, layers, "")
    path_matrix = report["matrix"]["phase_x_protocol_path"]
    paths = sorted({path for row in path_matrix.values() for path in row})
    if paths:
        render_matrix("phase × protocol_path", path_matrix, paths, "仅故障用例，正常用例单独统计")
    grid = report["target_grid"]
    print(f"目标矩阵覆盖: {len(grid['covered'])}/{len(grid['covered']) + len(grid['missing'])}")
    for entry in grid["covered"]:
        print(f"  [covered] {entry['phase']} × {entry['fault_layer']}: {', '.join(entry['cases'])}")
    for entry in grid["missing"]:
        print(f"  [MISSING] {entry['phase']} × {entry['fault_layer']}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--json", action="store_true", help="机读输出")
    parser.add_argument("--strict", action="store_true", help="目标矩阵有缺口时退出码 1")
    args = parser.parse_args()
    report = build_report(load_cases())
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=1))
    else:
        print_text(report)
    if args.strict and report["target_grid"]["missing"]:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
