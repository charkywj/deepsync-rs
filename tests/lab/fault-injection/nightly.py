"""Nightly inventory and independent assertions for isolated lab observations."""
import argparse
import importlib
import shutil
from fixtures.smb_tree import prepare
from smb_cases import PHASES
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import uuid

engine = importlib.import_module("run-fault-case")
LOCAL = {"MT_DSET-ANY-0001", "FI_PRC-CSYNC_LOC_LOC-0001", "FI_NET-FSYNC_LOC_LOC-0001"}


def matrix():
    return (c.raw["scenario"] for c in engine.load_cases() if "scenario" in c.raw)


def require(ok, field):
    if not ok:
        raise ValueError(field)


def valid_id(value):
    return isinstance(value, str) and bool(value.strip())


def verify_interruption(data, scan):
    before = data["interruption"]
    require(valid_id(before["execution"]) and valid_id(data["execution"])
            and before["execution"] != data["execution"]
            and before["job_id"] == data["job_id"] and valid_id(data["job_id"])
            and before["exit_observed"] is True and 0 < before["progress"] < 1
            and before["exit_ms"] <= before["snapshot_ms"] < data["resume_ms"],
            "interruption evidence")
    if scan:
        generation = before["generation_before"]
        # A fresh scan may have no published generation. Require explicit read evidence.
        require((type(generation) is int and generation >= 0) or valid_id(generation)
                or (generation is None and before.get("confirmed_absent_before") is True
                    and before.get("confirmed_absent_at_snapshot") is True), "generation evidence")
        require(before["delete_detection_started"] is False
                and type(generation) is type(before["generation_at_snapshot"])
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
        require(not page.get("Delimiter") and not page.get("CommonPrefixes"), "grouped listing")
        require(page["Prefix"] == prefix and page["Uploads"] == [], "incomplete upload")
        require((page.get("KeyMarker") or None, page.get("UploadIdMarker") or None) == marker
                and marker not in seen, "pagination gap")
        seen.add(marker)
        more = index < len(pages) - 1
        require(page["IsTruncated"] is more, "missing or extra page")
        if more:
            marker = (page["NextKeyMarker"], page.get("NextUploadIdMarker") or None)
            require(marker[0], "missing next key")


def verify_power(case, data):
    cluster = case.get("fault") == "cluster-power"
    expected = [0, 1, 2] if cluster else [case["node"]]
    windows = data["power_windows"]
    require(sorted(data["offline"]) == expected == sorted(w["node"] for w in windows),
            "power targets")
    start = max(w["off_ms"] for w in windows)
    end = min(w["on_ms"] for w in windows)
    require(0 <= start < end, "no simultaneous outage")
    if cluster:
        require(data["rerun"] is True and data["resume_ms"] >= max(w["on_ms"] for w in windows),
                "restart before power restoration")
    else:
        executor = data["executor_node"]
        require(data["role"] == case["role"] and executor in range(3)
                and (executor == case["node"]) == (case["role"] == "executor"), "executor role")
        require(start <= data["probe_ms"] < end and data["degraded_write_ok"] is True,
                "degraded write")
        if case["role"] == "before-start":
            require(start <= data["task_started_ms"] < end, "startup window")


def verify_restore(case, result):
    require(result["healthy"] is True, "health")
    if case.get("manifest", {}).get("scenario", case).get("fault") in ("node-power", "cluster-power") or (
            case.get("manifest", {}).get("id") == "FI_PWR-FSYNC_NFS3_LOC-0001"):
        require(sorted(result["healthy_replica_nodes"]) == [0, 1, 2], "replica health")


def expected_target(fixture):
    # delete_target=false preserves old paths, including the source of a rename.
    files = dict(fixture["baseline"]["files"])
    if "after" in fixture:
        files.update(fixture["after"]["files"])
    return {path: item["sha256"] for path, item in files.items()}


def verify(case, data, fixture=None):
    if "manifest" in case:
        spec = case["manifest"]
        if "scenario" in spec:
            require(data["id"] == spec["id"] and data["exit_code"] == 0, "case outcome")
            return verify(spec["scenario"], data, fixture)
        require(data["id"] == spec["id"], "manifest")
        for check in spec["keywords"]["verify"]:
            require(data["checks"][check] is True, check)
        if spec["id"] == "FI_PWR-FSCAN_NFS3-0001":
            verify_interruption(data, True)
        if spec["keywords"]["phase"].startswith("scan."):
            budget = spec["budget"]
            verify_timing(data, engine.parse_duration(budget["detect"]) * 1000,
                          engine.parse_duration(budget["scan_recovery_window"]) * 1000)
        if spec["id"] == "FI_PWR-FSYNC_NFS3_LOC-0001":
            require(len(data["offline"]) == 1 and data["offline"][0] in range(3), "offline node")
            verify_power(dict(role="before-start", node=data["offline"][0]), data)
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
        if phase == "migrate.resume":
            require(64 * 1024**2 <= data["checkpoint_before"] < 96 * 1024**2
                    and data["checkpoint_file"] == "SMB 专项/large file.bin", "durable prefix")
    if fault != "normal":
        require(data["injected"] == fault and data["hits"] > 0, "fault")
        if case.get("role") != "before-start":
            require(0 < data["progress"] < 1, "trigger")
        if fault in ("node-power", "cluster-power"):
            verify_power(case, data)
        if fault == "node-power" and case["role"] == "before-start":
            # A healthy rerun cannot establish that the degraded start succeeded.
            require(valid_id(data["degraded_execution"])
                    and data["degraded_execution"] == data["execution"]
                    and data["degraded_exit_code"] == 0, "degraded execution")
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
        target = expected_target(fixture) if fixture is not None else data["source_hashes"]
        require(data["source_hashes"] and target == data["target_hashes"]
                and not data["partial_files"], "target")


def isolated(driver, case, evidence=None):
    spec = case.get("manifest", {})
    if evidence is None:
        evidence = engine.EVIDENCE_ROOT / uuid.uuid4().hex / spec.get("id", "driver")
    evidence.mkdir(mode=0o700, parents=True)
    (evidence / "case.json").write_text(json.dumps(case))
    with tempfile.TemporaryDirectory() as work:
        if "scenario" in spec or "D2" in spec.get("keywords", {}).get("dataset", []):
            root = Path(work) / "dataset"
            digest = prepare(root, spec["keywords"]["dataset"])
            case = dict(case, dataset_sha256=digest)
            shutil.copyfile(root / "manifest.json", evidence / "dataset.json")

        def call(action, timeout):
            out = subprocess.run([driver, action, work], input=json.dumps(case), text=True,
                                 stdout=subprocess.PIPE, timeout=timeout, check=True)
            result = json.loads(out.stdout)
            (evidence / (action + ".json")).write_text(json.dumps(result))
            return result

        ready = call("prepare", 60)
        require(ready["isolated"] is True and ready["watchdog_armed"] is True, "isolation")
        try:
            total = engine.parse_duration(spec.get("budget", {}).get("total"), 1800)
            result = call("run", total)
            fixture = None
            if "dataset_sha256" in case:
                require(result["dataset_sha256"] == case["dataset_sha256"], "dataset identity")
                fixture = json.loads((evidence / "dataset.json").read_text())
                final = fixture.get("after", fixture["baseline"])
                if "scenario" in spec:
                    require(sorted(result["observed_paths"]) == sorted(final["dirs"] + list(final["files"])),
                            "independent path inventory")
                    if spec["scenario"]["phase"].startswith("migrate"):
                        require(result["source_hashes"] == {k: v["sha256"] for k, v in final["files"].items()},
                                "fixture bytes")
            verify(case, result, fixture)
        finally:
            try:
                verify_restore(case, call("restore", 1200))
            except Exception as exc:
                raise RuntimeError("restore failed, stop suite and recover lab") from exc


def run_isolated(c):
    driver = os.getenv("LISA_FI_DRIVER")
    evidence = engine.EVIDENCE_ROOT / uuid.uuid4().hex / c.id
    verdict = dict(case_id=c.id, started_at=engine.utcnow(), status="failed")
    try:
        if not driver or not shutil.which(driver):
            evidence.mkdir(mode=0o700, parents=True)
            verdict.update(status="blocked", reason="missing executable LISA_FI_DRIVER")
            return 2
        isolated(driver, {"manifest": c.raw}, evidence)
        verdict["status"] = "passed"
        return 0
    except (ValueError, KeyError, TypeError, subprocess.SubprocessError, OSError) as exc:
        verdict["reason"] = type(exc).__name__
        return 1
    finally:
        if evidence.is_dir():
            engine.finish_verdict(verdict, evidence, verdict["status"])
        print(verdict["status"], c.id, verdict.get("reason", ""), evidence)


def run_selected(cases, overrides):
    for c in cases:
        issues = engine.validate_structure(c)
        if issues:
            raise engine.Blocked(f"{c.id}: {issues}")
    status = 0
    for c in cases:
        if c.id in LOCAL:
            result = engine.run_case(c, overrides)
        else:
            with engine.acquire_lock():
                result = run_isolated(c)
        status = max(status, result)
    return status


def smb_inventory():
    cases = [c for c in engine.load_cases() if c.source == "manifest/smb-lisa.json"]
    require(len(cases) == 156 and all("scenario" in c.raw for c in cases), "SMB inventory")
    return cases


def preflight(cases):
    # No driver calls or changes to any shared storage during preflight.
    driver = os.getenv("LISA_FI_DRIVER")
    available = bool(driver and shutil.which(driver))
    print(f"LISA_FI_DRIVER executable: {available}", flush=True)
    with tempfile.TemporaryDirectory() as work:
        checked = {}
        for c in cases:
            require(not engine.validate_structure(c), c.id)
            datasets = tuple(c.keywords["dataset"])
            if datasets not in checked:
                root = Path(work) / "-".join(datasets)
                digest = prepare(root, list(datasets))
                require(prepare(root, list(datasets), verify=True) == digest, "fixture digest")
                checked[datasets] = digest
            print("validated", c.id, "+".join(datasets), checked[datasets][:12])
        print(f"Validated {len(cases)} SMB/LiSA plans and {len(checked)} fixture sets. E2E executed: 0.")
    if not available:
        print("BLOCKED: LISA_FI_DRIVER executable not found on this runner.")
        return 2
    return 0


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--suite", choices=["all", "smb-lisa", "smb-lisa-preflight"], default="all")
    suite = parser.parse_args().suite
    cases = engine.load_cases() if suite == "all" else smb_inventory()
    require(all(c.gate == "nightly" for c in cases), "non-nightly case")
    if suite == "all":
        require(LOCAL <= {c.id for c in cases}, "missing local cases")
    if suite == "smb-lisa-preflight":
        return preflight(cases)
    return run_selected(cases, {})


if __name__ == "__main__":
    sys.exit(main())
