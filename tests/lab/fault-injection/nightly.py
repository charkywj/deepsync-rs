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


def verify_interruption(data, scan):
    before = data["interruption"]
    require(before["execution"] and before["execution"] != data["execution"]
            and before["job_id"] == data["job_id"] and data["job_id"]
            and before["exit_observed"] is True and 0 < before["progress"] < 1
            and before["exit_ms"] <= before["snapshot_ms"] < data["resume_ms"],
            "interruption evidence")
    if scan:
        require(before["delete_detection_started"] is False
                and before["generation_before"] == before["generation_at_snapshot"]
                and 0 <= before["checkpoint"] <= before["durable_rows"], "scan snapshot")


def verify_timing(data, detect_ms, recovery_ms):
    detected = data["detected_ms"]
    require(0 <= detected - data["injected_ms"] <= detect_ms, "detection")
    if recovery_ms is not None:
        require(0 <= data["recovered_or_stopped_ms"] - detected <= recovery_ms, "recovery")


def verify_uploads(data):
    prefix = data["run_prefix"]
    pages = data["upload_pages"]
    require(data["CompleteMultipartUpload_503"] > 0 and prefix and pages
            and data["list_operation"] == "ListMultipartUploads", "multipart")
    marker = (None, None)
    seen = set()
    for index, page in enumerate(pages):
        require(page["Prefix"] == prefix and page["Uploads"] == [], "incomplete upload")
        require((page.get("KeyMarker") or None, page.get("UploadIdMarker") or None) == marker
                and marker not in seen, "pagination gap")
        seen.add(marker)
        more = index < len(pages) - 1
        require(page["IsTruncated"] is more, "missing or extra page")
        if more:
            marker = (page["NextKeyMarker"], page.get("NextUploadIdMarker") or None)
            require(marker[0], "missing next key")


def verify(case, data):
    if "manifest" in case:
        spec = case["manifest"]
        require(data["id"] == spec["id"], "manifest")
        for check in spec["keywords"]["verify"]:
            require(data["checks"][check] is True, check)
        if spec["id"] == "FI_PWR-FSCAN_NFS3-0001":
            verify_interruption(data, True)
            budget = spec["budget"]
            verify_timing(data, engine.parse_duration(budget["detect"]) * 1000,
                          engine.parse_duration(budget["scan_recovery_window"]) * 1000)
        if "CIFS_S3" in spec["id"]:
            verify_uploads(data)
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
        if fault == "cluster-power" or case.get("role") == "executor":
            verify_interruption(data, phase.startswith("scan"))
        if fault.endswith("loss"):
            require(data["other_network_up"] is True, "network")
            bounded = phase.startswith("scan") and data["dependency"] in ("source", "clickhouse")
            verify_timing(data, 30000, 3000 if bounded else None)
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
