"""Nightly inventory and independent assertions for isolated lab observations."""
import importlib
import itertools
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import uuid

engine = importlib.import_module("run-fault-case")
PHASES = [f"{op}.{mode}" for op in ("scan", "migrate") for mode in ("full", "incremental", "resume")]
LOCAL = {"MT_DSET-ANY-0001", "FI_PRC-CSYNC_LOC_LOC-0001", "FI_NET-FSYNC_LOC_LOC-0001"}


def matrix():
    for phase in PHASES:
        paths = ["smb-rs->local"]
        if phase.startswith("migrate"):
            paths += ["local->smb-rs", "smb-rs->smb-rs"]
        for path in paths:
            faults = ["normal", "business-loss", "management-loss", "cluster-power",
                      "access-denied", "session-reset", "share-unavailable"]
            if path.endswith("smb-rs"):
                faults += ["disk-full", "rename-denied", "sharing-violation"]
            for fault in faults:
                yield dict(phase=phase, path=path, fault=fault)
        for node, role in itertools.product(range(3), ["executor", "peer", "before-start"]):
            yield dict(phase=phase, path=paths[0], fault="node-power", node=node, role=role)


def require(ok, field):
    if not ok:
        raise ValueError(field)


def verify(case, data):
    if "manifest" in case:
        spec = case["manifest"]
        require(data["id"] == spec["id"], "manifest")
        for check in spec["keywords"]["verify"]:
            require(data["checks"][check] is True, check)
        if "CIFS_S3" in spec["id"]:
            require(data["CompleteMultipartUpload_503"] > 0 and not data["open_uploads"], "multipart")
        return
    phase = case["phase"]
    fault = case["fault"]
    require(data["case"] == case and data["client"] == "smb-rs", "identity")
    if phase.endswith("incremental"):
        require(data["baseline_committed"] and data["delta_applied"], "delta")
    if phase.endswith("resume"):
        require(data["checkpoint_before"] > 0 and data["resume_started"], "resume")
    if fault != "normal":
        require(data["injected"] == fault and data["hits"] > 0, "fault")
        if case.get("role") != "before-start":
            require(0 < data["progress"] < 1, "trigger")
        if fault == "node-power":
            require(data["offline"] == [case["node"]] and data["role"] == case["role"], "node")
        if fault == "cluster-power":
            require(sorted(data["offline"]) == [0, 1, 2] and data["rerun"], "restart")
        if fault.endswith("loss"):
            require(data["other_network_up"] and 0 <= data["detect_ms"] <= 30000, "network")
            if phase.startswith("scan") and data["dependency"] in ("source", "clickhouse"):
                require(0 <= data["recovery_ms"] <= 3000, "recovery")
    errors = data["expected_errors"]
    if fault in ("access-denied", "share-unavailable", "disk-full", "rename-denied", "sharing-violation"):
        require(errors and all(e["reason"] == fault and e["path"] for e in errors), "cause")
    elif fault == "normal":
        require(not errors, "normal")
    if fault == "session-reset":
        require(not errors and data["reconnected"], "transient")
    report = data["callback"]
    require(report["execution"] == data["execution"] and report["errors"] == errors, "callback")
    require(report["error_count"] == len(errors), "count")
    require(data["ch_report"] == report, "ch_report")
    expected = data["expected_rows"]
    require(expected and sorted(data["ch_rows"]) == sorted(expected)
            and len(set(expected)) == len(expected), "ch_rows")
    require(data["committed"] and not data["premature_commit"], "generation")
    if phase.startswith("scan"):
        require(not data["premature_delete"] and data["checkpoint"] <= len(expected), "checkpoint")
    else:
        require(data["source_hashes"] and data["source_hashes"] == data["target_hashes"]
                and not data["partial_files"], "target")


def isolated(driver, case):
    evidence = engine.EVIDENCE_ROOT / uuid.uuid4().hex
    evidence.mkdir(mode=0o700, parents=True)
    (evidence / "case.json").write_text(json.dumps(case))
    with tempfile.TemporaryDirectory() as work:
        def call(action, timeout):
            out = subprocess.run([driver, action, work], input=json.dumps(case), text=True,
                                 stdout=subprocess.PIPE, timeout=timeout, check=True)
            result = json.loads(out.stdout)
            (evidence / (action + ".json")).write_text(json.dumps(result))
            return result
        ready = call("prepare", 60)
        require(ready["isolated"] is True and ready["watchdog_armed"] is True, "isolation")
        try:
            verify(case, call("run", 1800))
        finally:
            try:
                require(call("restore", 1200)["healthy"] is True, "health")
            except Exception as exc:
                raise RuntimeError("restore failed, stop suite and recover lab") from exc


def main():
    failed = False
    for c in engine.load_cases():
        issues = engine.validate_structure(c)
        require(c.gate == "nightly" and not issues, (c.id, issues))
        if c.id in LOCAL:
            failed |= engine.run_case(c, {}) != 0
    driver = os.getenv("LISA_FI_DRIVER")
    inventory = list(matrix()) + [{"manifest": c.raw} for c in engine.load_cases() if c.id not in LOCAL]
    for case in inventory:
        label = case.get("manifest", {}).get("id", case)
        if not driver:
            print("blocked", label, "missing LISA_FI_DRIVER")
            failed = True
            continue
        try:
            isolated(driver, case)
            print("passed", label)
        except (ValueError, KeyError, subprocess.SubprocessError, OSError) as exc:
            print("failed", label, type(exc).__name__)
            failed = True
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
