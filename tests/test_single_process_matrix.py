import hashlib
import importlib.util
import json
import os
import pathlib
import shutil
import signal
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest
import uuid

ROOT = pathlib.Path(__file__).resolve().parents[1]
VALIDATOR_PATH = ROOT / "tests" / "lab" / "validate-single-process-matrix.py"
LIFECYCLE_PATH = ROOT / "tests" / "lab" / "run-and-reconcile-single-process-matrix.sh"
OPERATION_PATH = ROOT / "tests" / "lab" / "run-single-matrix-operation.py"


def load_validator():
    spec = importlib.util.spec_from_file_location("single_matrix_validator", VALIDATOR_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class SingleProcessMatrixTest(unittest.TestCase):
    def setUp(self):
        self.validator = load_validator()
        self.profiles = list(self.validator.PROFILES)

    def report(self):
        cells = []
        transfers = []
        for source in self.profiles:
            for destination in self.profiles:
                cells.append({
                    "gate_id": f"TS-SINGLE/{source}__{destination}",
                    "source_profile": source,
                    "destination_profile": destination,
                    "outcome": "passed",
                    "fixture_set": "single-process-functional-v1",
                    "started_at": "2026-08-31T00:00:00Z",
                    "completed_at": "2026-08-31T00:00:01Z",
                    "environment_fingerprint": f"lab/{source}/{destination}",
                    "artifact_links": [f"cell:{source}__{destination}"],
                    "expected_sha256": "d" * 64,
                    "readback_sha256": "d" * 64,
                })
                for phase, endpoints in (
                    ("preload", ["local:source", f"{source}:source"]),
                    ("copy", [f"{source}:source", f"{destination}:destination"]),
                    ("readback", [f"{destination}:destination", "local:destination"]),
                ):
                    transfers.append({
                        "operation": f"{source}__{destination}.{phase}",
                        "endpoints": endpoints,
                        "status": "passed",
                        "exit_code": 0,
                        "write_outcome": "acknowledged",
                    })
        run_id = "release-matrix-test"
        return {
            "schema_version": 3,
            "phases": {"execution": 0, "cleanup": 0},
            "source_state": "clean",
            "repository": "JayTsu-sh/deepsync-rs",
            "exact_commit": "a" * 40,
            "dependency_commits": {"data-mover-rs": "b" * 40},
            "run_id": run_id,
            "status": "completed",
            "producer_outcome": "success",
            "cifs": {
                "scope": "opaque-cifs-scope",
                "run_id": run_id,
                "setup": "passed",
                "cleanup": {"source": "passed", "destination": "passed"},
            },
            "mode": "deepsync_single_process",
            "cleanup": {"hdfs": "passed", "s3_dxn": "passed", "cifs": "passed"},
            "operations": transfers + [
                {"operation": name, "status": "passed", "exit_code": 0, "write_outcome": outcome}
                for name, outcome in (
                    ("hdfs.delete", "acknowledged"),
                    ("dxn.recheck", "not_indicated"),
                    ("dxn.abort", "acknowledged"),
                    ("dxn.delete", "acknowledged"),
                    ("dxn.verify", "not_indicated"),
                    ("cifs.prepare.source", "not_indicated"),
                    ("cifs.claim.source", "acknowledged"),
                    ("cifs.verify.destination", "not_indicated"),
                    ("cifs.delete.source", "acknowledged"),
                    ("cifs.delete.destination", "acknowledged"),
                )
            ],
            "cells": cells,
        }

    def validate(self, report):
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory) / "report.json"
            path.write_text(json.dumps(report), encoding="utf-8")
            return self.validator.validate(path)

    def test_cleanup_diagnostics_only_use_typed_marker(self):
        with tempfile.TemporaryDirectory() as directory:
            log = pathlib.Path(directory) / "cleanup.log"
            log.write_text("Authentication in path\nHDFS_CLEANUP_FAILURE=Capacity\nsecret-value\n")
            command = 'source tests/lab/common.sh; report_hdfs_cleanup_failure 1 "$1"'
            result = subprocess.run(["bash", "-c", command, "_", str(log)], check=False, cwd=ROOT, capture_output=True, text=True)
            self.assertIn("Capacity", result.stderr)
            self.assertNotIn("Authentication", result.stderr)
            self.assertNotIn("secret-value", result.stderr)

    def test_complete_64_cell_report_passes(self):
        self.validator.validate_report(self.report())

    def test_hdfs_recovery_uses_private_intent_and_refuses_unknown_writes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory) / "evidence"
            root.mkdir()
            script = ROOT / "tests/lab/single-matrix-evidence.py"

            def evidence(*args, check=True):
                return subprocess.run(
                    [sys.executable, str(script), args[0], str(root), *args[1:]],
                    check=check, capture_output=True, text=True,
                )

            run_id = "nightly-hdfs-recovery"
            scope = f"nightly-{hashlib.sha256(run_id.encode()).hexdigest()}-matrix"
            evidence("init", run_id, "a" * 40, "b" * 40, "clean", "hdfs", "")
            self.assertEqual(evidence("hdfs-recovery", run_id).stdout.strip(), "legacy")
            target = (scope, "hdfs://ci@hdfscluster/tmp/lab", "/anchor", "BP-test")
            evidence("register-hdfs", *target, "10.128.135.164", "d" * 64)
            self.assertEqual(evidence("hdfs-recovery", run_id).stdout.strip(), "10.128.135.164")
            self.assertEqual(evidence("hdfs-recovery", "nightly-other").stdout.strip(), "blocked")
            self.assertNotIn("BP-test", (root / "matrix.json").read_text())
            evidence("match-hdfs", *target, "d" * 64)
            self.assertNotEqual(evidence("match-hdfs", *target, "e" * 64, check=False).returncode, 0)
            evidence("begin", "hdfs__local.copy", "true", "hdfs:source", "local:destination")
            evidence("interrupt")
            self.assertEqual(evidence("hdfs-recovery", run_id).stdout.strip(), "blocked")

    def test_hdfs_recovery_blocks_authorization_errors_and_bounds_transport_retries(self):
        script = ROOT / "tests/lab/single-matrix-evidence.py"
        run_id = "nightly-hdfs-delete"
        scope = f"nightly-{hashlib.sha256(run_id.encode()).hexdigest()}-matrix"
        for failure, allowed in (("Connectivity", 3), ("PermissionDenied", 1), ("InvalidInput", 1)):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as directory:
                root = pathlib.Path(directory) / "evidence"
                root.mkdir()

                def evidence(command, *args):
                    return subprocess.run(
                        [sys.executable, str(script), command, str(root), *args],
                        check=True, capture_output=True, text=True,
                    ).stdout.strip()

                log = pathlib.Path(directory) / "private.log"
                log.write_text(f"HDFS_CLEANUP_FAILURE={failure}\n")
                evidence("init", run_id, "a" * 40, "b" * 40, "clean", "hdfs", "")
                evidence("register-hdfs", scope, "hdfs://ci@hdfscluster/tmp/lab", "/anchor",
                         "BP-test", "10.128.135.164", "d" * 64)
                for _ in range(allowed):
                    self.assertEqual(evidence("hdfs-recovery", run_id), "10.128.135.164")
                    attempt = evidence("begin", "hdfs.delete", "true", "hdfs:destination")
                    # An authority error in the log survives a watchdog exit.
                    evidence("finish", attempt, "124", str(log))
                self.assertEqual(evidence("hdfs-recovery", run_id), "blocked")

    def test_aggregate_requires_both_original_phases(self):
        for phase in ("execution", "cleanup"):
            for code in (None, False, 1, 143):
                with self.subTest(phase=phase, code=code):
                    report = self.report()
                    report["phases"][phase] = code
                    with self.assertRaisesRegex(ValueError, "both finish successfully"):
                        self.validator.validate_report(report)

    def test_completed_report_cannot_contradict_observed_outcomes(self):
        for field in ("producer_outcome", "initial_finalizer_outcome", "lifecycle_outcome"):
            for outcome in ("failure", "cancelled"):
                with self.subTest(field=field, outcome=outcome):
                    report = self.report()
                    report[field] = outcome
                    with self.assertRaisesRegex(ValueError, "outcome"):
                        self.validator.validate_report(report)

    def test_passing_cells_require_matching_attempts_for_each_phase(self):
        for phase in ("preload", "copy", "readback"):
            name = f"cifs_fas2750__hdfs.{phase}"
            for replacement in (None, {"status": "failed"}, {"status": "interrupted"},
                                {"exit_code": 1}, {"endpoints": []}, {"write_outcome": "unknown"}):
                with self.subTest(phase=phase, replacement=replacement):
                    report = self.report()
                    success = next(attempt for attempt in report["operations"] if attempt["operation"] == name)
                    if replacement is None:
                        report["operations"].remove(success)
                    else:
                        report["operations"].append({**success, **replacement})
                    with self.assertRaisesRegex(ValueError, name):
                        self.validator.validate_report(report)
                    if replacement is not None:
                        report["operations"].append(success)
                        self.validator.validate_report(report)

    def test_latest_operation_attempt_must_support_the_cleanup_summary(self):
        for operation in ("cifs.delete.source", "hdfs.delete", "dxn.recheck", "dxn.verify", "cifs.verify.destination"):
            with self.subTest(operation=operation):
                report = self.report()
                success = next(item for item in report["operations"] if item["operation"] == operation)
                failed = {**success, "status": "failed", "exit_code": 1, "write_outcome": "unknown"}
                report["operations"].append(failed)
                with self.assertRaisesRegex(ValueError, operation):
                    self.validator.validate_report(report)
                if operation == "cifs.delete.source":
                    success = {**success, "write_outcome": "not_indicated"}
                report["operations"].append(dict(success))
                self.validator.validate_report(report)

    def test_cleanup_summary_requires_operation_evidence_with_a_known_outcome(self):
        for replacement in (None, {"write_outcome": "unknown"}, {"exit_code": 1}, {"status": "interrupted"}):
            with self.subTest(replacement=replacement):
                report = self.report()
                success = report["operations"].pop()
                if replacement is not None:
                    report["operations"].append({**success, **replacement})
                with self.assertRaisesRegex(ValueError, "cifs.delete.destination"):
                    self.validator.validate_report(report)

    def test_failed_cleanup_rejects_an_otherwise_passing_matrix(self):
        report = self.report()
        report["cleanup"]["hdfs"] = "failed"
        with self.assertRaisesRegex(ValueError, "cleanup must pass"):
            self.validator.validate_report(report)

    def test_failed_cifs_cleanup_rejects_full_matrix(self):
        report = self.report()
        report["cleanup"]["cifs"] = "failed"
        with self.assertRaisesRegex(ValueError, "cleanup must pass"):
            self.validator.validate_report(report)

    def test_full_gate_requires_verified_scope_and_both_cleanup_roles(self):
        for key, value, message in (
            ("scope", "../peer", "scope must identify this matrix run"),
            ("setup", "verify_failed", "ownership verification and cleanup"),
            ("cleanup", {"source": "passed", "destination": "failed"}, "cleanup on both endpoints"),
        ):
            with self.subTest(key=key):
                report = self.report()
                report["cifs"][key] = value
                with self.assertRaisesRegex(ValueError, message):
                    self.validator.validate_report(report)

    def test_dirty_source_cannot_claim_an_exact_commit(self):
        report = self.report()
        report["source_state"] = "dirty"
        with self.assertRaisesRegex(ValueError, "clean source"):
            self.validator.validate_report(report)

    def test_cancelled_64_cell_report_is_rejected_even_if_cleanup_passes(self):
        report = self.report()
        report["status"] = "cancelled"
        with self.assertRaisesRegex(ValueError, "must be completed"):
            self.validator.validate_report(report)

    def test_passing_cell_without_matching_readback_is_rejected(self):
        report = self.report()
        report["cells"][0]["readback_sha256"] = "e" * 64
        with self.assertRaisesRegex(ValueError, "matching fixture and readback"):
            self.validator.validate_report(report)

    def test_duplicate_pair_is_rejected(self):
        report = self.report()
        report["cells"][-1] = dict(report["cells"][0])
        with self.assertRaisesRegex(ValueError, "complete ordered profile product"):
            self.validator.validate_report(report)

    def test_missing_exact_dependency_commit_is_rejected(self):
        report = self.report()
        report["dependency_commits"]["data-mover-rs"] = "moving-main"
        with self.assertRaisesRegex(ValueError, "exact commit"):
            self.validator.validate_report(report)

    def test_explicit_cifs_deferral_allows_only_the_non_cifs_product(self):
        report = self.report()
        active_profiles = [profile for profile in self.profiles if profile != "cifs_fas2750"]
        report["profiles"] = active_profiles
        report["deferred_profiles"] = ["cifs_fas2750"]
        report["cleanup"]["cifs"] = "not_attempted"
        cifs_operations = [
            item for item in report["operations"]
            if item["operation"].startswith("cifs.") or "cifs_fas2750" in item["operation"]
        ]
        report["operations"] = [item for item in report["operations"] if item not in cifs_operations]
        report["cifs"] = {
            "scope": None,
            "run_id": None,
            "setup": "not_attempted",
            "cleanup": {"source": "not_attempted", "destination": "not_attempted"},
        }
        report["cells"] = [
            cell
            for cell in report["cells"]
            if cell["source_profile"] in active_profiles and cell["destination_profile"] in active_profiles
        ]
        self.validator.validate_report(report)
        report["operations"].append(cifs_operations[0])
        with self.assertRaisesRegex(ValueError, "deferred CIFS"):
            self.validator.validate_report(report)

    def test_subset_without_explicit_cifs_deferral_is_rejected(self):
        report = self.report()
        active_profiles = [profile for profile in self.profiles if profile != "cifs_fas2750"]
        report["profiles"] = active_profiles
        report["cells"] = [
            cell
            for cell in report["cells"]
            if cell["source_profile"] in active_profiles and cell["destination_profile"] in active_profiles
        ]
        with self.assertRaisesRegex(ValueError, "explicit deferred profile"):
            self.validator.validate_report(report)

    def test_validator_cli_reports_explicit_cifs_deferral(self):
        report = self.report()
        report["operations"] = [
            item for item in report["operations"]
            if not item["operation"].startswith("cifs.") and "cifs_fas2750" not in item["operation"]
        ]
        report["cleanup"]["cifs"] = "not_attempted"
        report["cifs"] = {
            "scope": None,
            "run_id": None,
            "setup": "not_attempted",
            "cleanup": {"source": "not_attempted", "destination": "not_attempted"},
        }
        active_profiles = [profile for profile in self.profiles if profile != "cifs_fas2750"]
        report["profiles"] = active_profiles
        report["deferred_profiles"] = ["cifs_fas2750"]
        report["cells"] = [
            cell
            for cell in report["cells"]
            if cell["source_profile"] in active_profiles and cell["destination_profile"] in active_profiles
        ]
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory) / "report.json"
            path.write_text(json.dumps(report), encoding="utf-8")
            result = subprocess.run(
                [sys.executable, str(VALIDATOR_PATH), str(path)],
                check=True,
                capture_output=True,
                text=True,
            )
        self.assertIn("7 profiles, 49 independent cells, deferred=cifs_fas2750", result.stdout)

    def test_each_cell_requires_independent_artifact_identity(self):
        report = self.report()
        report["cells"][1]["artifact_links"] = report["cells"][0]["artifact_links"]
        with self.assertRaisesRegex(ValueError, "artifact identity"):
            self.validator.validate_report(report)

    def test_runner_and_nightly_own_the_eight_profile_gate(self):
        runner = (ROOT / "tests" / "lab" / "run-single-process-matrix.sh").read_text(encoding="utf-8")
        workflow = (ROOT / ".github" / "workflows" / "nightly.yml").read_text(encoding="utf-8")
        release = (ROOT / ".github" / "workflows" / "release-validation.yml").read_text(encoding="utf-8")
        self.assertIn("profiles=(local nfs3 nfs40 nfs41 cifs_fas2750 s3_standard s3_dxn hdfs)", runner)
        self.assertIn("run-single-process-matrix.sh", LIFECYCLE_PATH.read_text())
        self.assertNotIn("continue-on-error", workflow)
        self.assertNotIn("run_deepsync sync", runner)
        self.assertNotIn("run_deepsync integrity-check", runner)
        self.assertIn("single_process_matrix", runner)
        self.assertNotIn("deepsync rm", runner)
        self.assertIn('if [[ "$source" == "local" ]]; then', runner)
        self.assertIn('mkdir -p "$source_root"', runner)
        self.assertIn('if [[ "$destination" == "local" ]]; then', runner)
        self.assertIn('mkdir -p "$destination_root"', runner)
        self.assertIn('nfs3|nfs40|nfs41)', runner)
        self.assertIn("path=\"${root%%\\?*}\"", runner)
        self.assertIn("printf '%s/%s/%s?%s'", runner)
        self.assertIn("TS_SINGLE_DEFER_CIFS", runner)
        self.assertIn("deferred_profiles", runner)
        self.assertIn("TS-SINGLE 64-cell matrix", release)
        self.assertIn('TS_SINGLE_DEFER_CIFS: "false"', release)
        self.assertIn("TS-SINGLE 64-cell matrix", workflow)
        self.assertEqual(workflow.count("MATRIX_CIFS_SHARE: ${{ github.repository == 'charkywj/deepsync-rs' && 'ds_fork_ci' || 'deepsync_nightly' }}"), 1)
        share_binding = "LAB_CIFS_NIGHTLY_SHARE: ${{ env.MATRIX_CIFS_SHARE }}"
        self.assertNotIn("LAB_CIFS_NIGHTLY_SHARE:", workflow[:workflow.index("id: single_matrix")])
        self.assertIn(share_binding, workflow[workflow.index("id: single_matrix"):workflow.index("id: reconcile_matrix")])
        self.assertIn(share_binding, workflow[workflow.index("id: reconcile_matrix"):])
        self.assertIn('TS_SINGLE_DEFER_CIFS: "false"', workflow)
        self.assertNotIn("/var/lib/data-mover-lab/", release)
        for workflow_text in (workflow, release):
            matrix = workflow_text.index("id: single_matrix")
            reconcile = workflow_text.index("id: reconcile_matrix", matrix)
            finalize = workflow_text.index("--report-only", reconcile)
            upload = workflow_text.index("Upload TS-SINGLE matrix evidence", finalize)
            self.assertIn("if: ${{ always()", workflow_text[:matrix])
            self.assertIn(f'/tmp/terrasync-lab-tests.lock tests/lab/{LIFECYCLE_PATH.name}', workflow_text[matrix:reconcile])
            self.assertIn('"$RUN_ID" --hdfs-tunnel', workflow_text[matrix:reconcile])
            self.assertIn("always()", workflow_text[reconcile:finalize])
            for step in (reconcile, workflow_text.index("Finalize interrupted TS-SINGLE evidence", reconcile), upload):
                condition = workflow_text[step:].split("        if:", 1)[1].split("}}", 1)[0]
                self.assertIn("steps.single_matrix.outputs.state_created == 'true'", condition)
            self.assertIn("steps.single_matrix.outputs.reconciled != 'true'", workflow_text[reconcile:finalize])
            self.assertIn('"$RUN_ID" --hdfs-tunnel', workflow_text[reconcile:finalize])
            self.assertNotIn("--hdfs-tunnel", workflow_text[finalize:upload])
            self.assertEqual(workflow_text[reconcile:upload].count("steps.single_matrix.outputs.producer_outcome"), 2)
            self.assertEqual(workflow_text[reconcile:upload].count("steps.single_matrix.outputs.finalizer_outcome"), 2)
            self.assertEqual(workflow_text[reconcile:upload].count("LIFECYCLE_OUTCOME: ${{ steps.single_matrix.outcome }}"), 2)
            self.assertEqual(workflow_text[reconcile:upload].count("TS_SINGLE_WORKFLOW_CANCELLED: ${{ job.status == 'cancelled' }}"), 2)
            self.assertIn("always()", workflow_text[upload:])
            self.assertIn("~/.local/state/deepsync-single-matrix/", workflow_text[upload:])
        for secret in ("LAB_CIFS_NIGHTLY_USERNAME", "LAB_CIFS_NIGHTLY_PASSWORD",
                       "LAB_DXN_NIGHTLY_ACCESS_KEY", "LAB_DXN_NIGHTLY_SECRET_KEY"):
            self.assertIn(f"${{{{ secrets.{secret} }}}}", workflow)
            self.assertIn(f"${{{{ secrets.{secret} }}}}", release)
        self.assertTrue(VALIDATOR_PATH.stat().st_mode & 0o111)
        self.assertTrue((ROOT / "tests" / "lab" / "run-single-process-matrix.sh").stat().st_mode & 0o111)

    def test_release_ref_preflight_rejects_legacy_producer_before_lab_setup(self):
        release = (ROOT / ".github" / "workflows" / "release-validation.yml").read_text()
        start = release.index("      - name: Verify release ref supports the matrix lifecycle")
        end = release.index("\n      - ", start + 1)
        self.assertLess(end, release.index("tests/lab/health-check.sh"))
        self.assertIn("ref: ${{ inputs.ref || github.sha }}", release[:start])
        self.assertIn("github.ref == 'refs/heads/main'", release[:start])
        command = textwrap.dedent(release[start:end].partition("        run: |\n")[2])
        with tempfile.TemporaryDirectory() as directory:
            lab = pathlib.Path(directory) / "tests" / "lab"
            lab.mkdir(parents=True)
            for filename in (
                "run-single-process-matrix.sh", "with-hdfs-tunnel.sh", "reconcile-single-process-matrix.sh",
                "single-matrix-evidence.py", "single-process-matrix-common.sh", "common.sh",
                "run-s3-complete.sh", "s3_complete.py",
                LIFECYCLE_PATH.name, VALIDATOR_PATH.name, OPERATION_PATH.name,
            ):
                shutil.copy2(ROOT / "tests/lab" / filename, lab)
            subprocess.run(["bash", "-ec", command], cwd=directory, check=True)
            # 旧版脚本即使齐全，v6 仍可能产出 terrasync 二进制和证据目录。
            lifecycle = lab / LIFECYCLE_PATH.name
            lifecycle.write_text(lifecycle.read_text().replace("lifecycle contract v7", "lifecycle contract v6"))
            result = subprocess.run(["bash", "-ec", command], cwd=directory, capture_output=True)
            self.assertEqual(result.returncode, 2)
            shutil.copy2(LIFECYCLE_PATH, lifecycle)
            for script in lab.iterdir():
                with self.subTest(missing=script.name):
                    script.unlink()
                    result = subprocess.run(["bash", "-ec", command], check=False, cwd=directory, capture_output=True, text=True)
                    self.assertEqual(result.returncode, 2)
                    shutil.copy2(ROOT / "tests/lab" / script.name, lab)
            for name in (LIFECYCLE_PATH.name, "with-hdfs-tunnel.sh", "run-single-process-matrix.sh",
                         "single-matrix-evidence.py", VALIDATOR_PATH.name):
                with self.subTest(obsolete=name):
                    (lab / name).write_text("# obsolete")
                    result = subprocess.run(["bash", "-ec", command], check=False, cwd=directory, capture_output=True, text=True)
                    self.assertEqual(result.returncode, 2)
                    shutil.copy2(ROOT / "tests/lab" / name, lab)

    @unittest.skipUnless(sys.platform.startswith("linux"), "lab locking uses Linux flock")
    def test_producer_and_reconciler_share_the_lock_and_preserve_producer_status(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            lifecycle = pathlib.Path(shutil.copy2(LIFECYCLE_PATH, root))
            producer = root / "run-single-process-matrix.sh"
            reconcile = root / "reconcile-single-process-matrix.sh"
            producer.write_text('#!/bin/bash\necho "$1" > "$TS_SINGLE_CLAIM_FILE"\nexit "$PRODUCER_STATUS"\n')
            reconcile.write_text(textwrap.dedent('''\
                #!/bin/bash
                if flock --nonblock "$LOCK_FILE" true; then exit 10; fi
                printf '%s\\n' "$*" >> "$EVENTS"
                if [[ "$2" == --report-only ]]; then exit "$PUBLISH_STATUS"; fi
                exit "$FINALIZER_STATUS"
            '''))
            for script in (producer, reconcile):
                script.chmod(0o700)
            lock, events, output = (root / name for name in ("lock", "events", "output"))
            for code, finalizer_status, publish_status in ((0, 0, 0), (7, 0, 0), (0, 9, 0), (7, 9, 0), (0, 143, 0), (0, 0, 8)):
                outcome = "failure" if code else "success"
                finalizer_outcome = {0: "success", 143: "cancelled"}.get(finalizer_status, "failure")
                env = {
                    **os.environ,
                    "LOCK_FILE": str(lock),
                    "EVENTS": str(events),
                    "GITHUB_OUTPUT": str(output),
                    "PRODUCER_STATUS": str(code),
                    "FINALIZER_STATUS": str(finalizer_status),
                    "PUBLISH_STATUS": str(publish_status),
                }
                result = subprocess.run(
                    ["flock", "--no-fork", str(lock), str(lifecycle), "release-fixture", "--direct"],
                    check=False, env=env,
                    timeout=10,
                )
                self.assertEqual(result.returncode, code or finalizer_status or publish_status)
                self.assertEqual(events.read_text().splitlines()[-2:], [
                    f"release-fixture --direct {outcome}", f"release-fixture --report-only {outcome}  {finalizer_outcome}",
                ])
                expected = [f"producer_outcome={outcome}", f"finalizer_outcome={finalizer_outcome}"]
                if finalizer_status == publish_status == 0:
                    expected.append("reconciled=true")
                self.assertEqual(output.read_text().splitlines()[-len(expected):], expected)

    def write_run_fixture(self, directory, producer):
        state = pathlib.Path(directory) / "nightly-fixture"
        evidence = state / "evidence"
        evidence.mkdir(parents=True)
        report = self.report()
        run = {key: report[key] for key in ("schema_version", "phases", "repository", "exact_commit", "dependency_commits", "source_state", "run_id", "mode")}
        run.update(run_id="nightly-fixture", profiles=self.profiles, deferred_profiles=[], producer=producer, touched=["hdfs", "dxn"])
        (state / "run.json").write_text(json.dumps(run))
        (state / "cifs-receipt.json").write_text(json.dumps({"run_id": "nightly-fixture", "scope": "fixture"}))
        for cell in report["cells"]:
            (evidence / f'{cell["source_profile"]}__{cell["destination_profile"]}.json').write_text(json.dumps(cell))
        for operation in report["operations"]:
            (evidence / f'{operation["operation"]}.0001.json').write_text(json.dumps(operation))
        return state

    @unittest.skipUnless(sys.platform.startswith("linux"), "lab locking uses Linux flock")
    def test_duplicate_lifecycle_preserves_completed_run(self):
        with tempfile.TemporaryDirectory() as directory:
            state = self.write_run_fixture(directory, "finished")
            output = pathlib.Path(directory) / "workflow-output"
            output.touch()
            env = {**os.environ, "TS_SINGLE_STATE_ROOT": directory, "GITHUB_OUTPUT": str(output)}
            subprocess.run(
                [str(ROOT / "tests/lab/reconcile-single-process-matrix.sh"), state.name, "--report-only",
                 "success", "success", "success"],
                env=env, check=True, capture_output=True, timeout=15,
            )
            report = state / "evidence" / "matrix.json"
            self.validator.validate(report)
            (state / "driver").write_bytes(b"retained driver")
            (state / "run.lock").write_bytes(b"previous lock")

            def snapshot():
                return {p.relative_to(state): p.read_bytes() if p.is_file() else None for p in state.rglob("*")}

            before = snapshot()
            result = subprocess.run(
                [str(LIFECYCLE_PATH), state.name], check=False, env=env, capture_output=True, text=True, timeout=15,
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(json.loads(report.read_bytes())["status"], "completed")
            self.assertEqual(snapshot(), before)
            self.assertNotIn("state_created=true", output.read_text())
            self.assertNotIn("reconciled=true", output.read_text())

    def test_recovery_reports_producer_and_lifecycle_outcomes_separately(self):
        for mode in ("--direct", "--report-only"):
            for producer, producer_outcome, lifecycle_outcome, finalizer, expected in (
                ("finished", "success", "failure", "", "failed"),
                ("finished", "success", "", "failure", "failed"),
                ("finished", "success", "success", "cancelled", "cancelled"),
                ("finished", "success", "success", "", "completed"),
                ("finished", "failure", "failure", "", "incomplete"),
                ("failed", "failure", "failure", "", "incomplete"),
                ("running", "failure", "failure", "", "incomplete"),
                ("finished", "success", "cancelled", "", "cancelled"),
                ("cancelled", "success", "success", "", "cancelled"),
                ("cancelled", "failure", "failure", "", "failed"),
            ):
                with self.subTest(mode=mode, producer=producer, lifecycle=lifecycle_outcome), tempfile.TemporaryDirectory() as directory:
                    state = self.write_run_fixture(directory, producer)
                    evidence = state / "evidence"
                    if producer_outcome == "success" and lifecycle_outcome == "failure":
                        unreadable_attempt = evidence / "cifs.delete.source.0002.json"
                        unreadable_attempt.write_text("{")
                        initial = subprocess.run(
                            [str(ROOT / "tests/lab/reconcile-single-process-matrix.sh"), "nightly-fixture", "--direct", "success", "failure"],
                            check=False, env={**os.environ, "TS_SINGLE_STATE_ROOT": directory},
                            capture_output=True, text=True, timeout=15,
                        )
                        self.assertNotEqual(initial.returncode, 0, initial.stderr)
                        self.assertIn("JSONDecodeError", initial.stderr)
                        self.assertEqual(json.loads((state / "run.json").read_text())["lifecycle_outcome"], "failure")
                        unreadable_attempt.unlink()
                    result = subprocess.run(
                        [str(ROOT / "tests/lab/reconcile-single-process-matrix.sh"), "nightly-fixture", mode,
                         producer_outcome, lifecycle_outcome, finalizer],
                        check=False, env={**os.environ, "TS_SINGLE_STATE_ROOT": directory}, capture_output=True, text=True, timeout=15,
                    )
                    self.assertEqual(result.returncode, 0, result.stderr)
                    published = json.loads((evidence / "matrix.json").read_text())
                    self.assertEqual(published["status"], expected)
                    self.assertEqual(published["producer_outcome"], producer_outcome)
                    self.assertEqual(published.get("lifecycle_outcome", ""), lifecycle_outcome)
                    if finalizer:
                        self.assertEqual(published["initial_finalizer_outcome"], finalizer)
                    else:
                        self.assertNotIn("initial_finalizer_outcome", published)
                    if expected == "failed":
                        self.assertEqual(published["cleanup"], {"hdfs": "passed", "s3_dxn": "passed", "cifs": "passed"})
                    omitted = subprocess.run(
                        [str(ROOT / "tests/lab/reconcile-single-process-matrix.sh"), "nightly-fixture", "--report-only", "success"],
                        check=False, env={**os.environ, "TS_SINGLE_STATE_ROOT": directory}, capture_output=True, text=True, timeout=15,
                    )
                    self.assertEqual(omitted.returncode, 0, omitted.stderr)
                    self.assertEqual(json.loads((evidence / "matrix.json").read_text())["status"], expected)
                    retry = subprocess.run(
                        [str(ROOT / "tests/lab/reconcile-single-process-matrix.sh"), "nightly-fixture", "--report-only",
                         "success", "success", "success"],
                        check=False, env={**os.environ, "TS_SINGLE_STATE_ROOT": directory}, capture_output=True, text=True, timeout=15,
                    )
                    self.assertEqual(retry.returncode, 0, retry.stderr)
                    retried = json.loads((evidence / "matrix.json").read_text())
                    self.assertEqual(retried["status"], expected)
                    for field in ("producer_outcome", "lifecycle_outcome", "initial_finalizer_outcome"):
                        if field in published:
                            self.assertEqual(retried[field], published[field])
                    if producer_outcome == "success" and lifecycle_outcome == "failure":
                        # Actions cancellation is independent of the original lifecycle step result.
                        cancelled = subprocess.run(
                            [str(ROOT / "tests/lab/reconcile-single-process-matrix.sh"), "nightly-fixture", mode, "", "failure", ""],
                            check=False, env={**os.environ, "TS_SINGLE_STATE_ROOT": directory, "TS_SINGLE_WORKFLOW_CANCELLED": "true"},
                            capture_output=True, text=True, timeout=15,
                        )
                        self.assertEqual(cancelled.returncode, 0, cancelled.stderr)
                        report = json.loads((evidence / "matrix.json").read_text())
                        self.assertEqual(report["status"], "cancelled")
                        self.assertEqual(report["producer_outcome"], "success")
                        self.assertEqual(report["lifecycle_outcome"], "failure")

    def test_cell_evidence_tracks_current_shares_and_bucket(self):
        lab = ROOT / "tests/lab"
        spec = importlib.util.spec_from_file_location("matrix_evidence", lab / "single-matrix-evidence.py")
        evidence = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(evidence)
        env = {
            "LAB_SOURCE_DATA": "src", "LAB_DEST_DATA": "dst",
            "LAB_NFS40_DATA": "dxn", "LAB_NFS40_EXPORT": "/isolated",
            "LAB_DXN_S3_ENDPOINT": "http://dxn:8184", "LAB_DXN_S3_BUCKET": "private-bucket",
            "LAB_HDFS_FINGERPRINT": "test-route", "LAB_DXN_S3_SECRET_KEY": "do-not-report",
        }
        driver = (ROOT / "crates/app/examples/single_process_matrix/cifs.rs").read_text()
        for key, value in zip(("Source", "Destination"), evidence.CIFS_SERVERS, strict=True):
            self.assertIn(f'Self::{key} => "{value}"', driver)
        self.assertIn(f'const SHARE: &str = "{evidence.CIFS_SHARE}"', driver)
        self.assertIn("share: String", driver)
        self.assertIn("owned.share != share", driver)
        self.assertEqual(evidence.fingerprint("cifs_fas2750", env), "fas2750/10.128.61.102+10.128.61.103/deepsync_nightly")
        env["LAB_CIFS_NIGHTLY_SHARE"] = "ds_fork_ci"
        self.assertEqual(evidence.fingerprint("cifs_fas2750", env), "fas2750/10.128.61.102+10.128.61.103/ds_fork_ci")
        env["LAB_CIFS_NIGHTLY_SHARE"] = "unrelated"
        with self.assertRaises(ValueError):
            evidence.fingerprint("cifs_fas2750", env)
        self.assertEqual(evidence.fingerprint("nfs40", env), "dxn-nfs40/dxn/isolated")
        self.assertEqual(evidence.fingerprint("s3_dxn", env), "shared-real-dxn/http://dxn:8184/private-bucket")
        self.assertEqual(evidence.fingerprint("hdfs", env), "test-route")
        for name in ("nfs3", "nfs41", "s3_standard"):
            self.assertIn("src-to-dst", evidence.fingerprint(name, env))

    def test_run_id_is_cleanable_before_matrix_setup(self):
        for run, expected in (("nightly-a..b", 2), ("release-../peer", 2),
                              ("nightly-123-1", 0), ("release-a.b", 0)):
            with self.subTest(run=run):
                result = subprocess.run(
                    ["bash", "-ec", 'source tests/lab/single-process-matrix-common.sh; matrix_paths "$1"', "_", run],
                    cwd=ROOT, capture_output=True, text=True, check=False,
                )
                self.assertEqual(result.returncode, expected, result.stderr)

    def test_nfs40_uses_fixture_owner_and_run_scoped_path(self):
        runner = (ROOT / "tests/lab/run-single-process-matrix.sh").read_text()
        common = (ROOT / "tests/lab/single-process-matrix-common.sh").read_text()
        functions = common[common.index("nfs40_uid="):common.index("matrix_prefix=")]
        functions += runner[runner.index("profile_root_url()"):runner.index("cell_transfer()")]
        script = """
            set -eu
            id() { case "$1" in -u) echo 1001 ;; -g) echo 2002 ;; esac; }
            LAB_SOURCE_DATA=src LAB_DEST_DATA=dst LAB_NFS40_DATA=dxn LAB_NFS40_EXPORT=/lab
            run_id=nightly-123-1
        """ + functions + "storage_url destination nfs40 local__nfs40"
        result = subprocess.run(["bash", "-c", script], capture_output=True, text=True, check=True)
        self.assertEqual(result.stdout, "nfs://dxn/lab:/ci-1001/nightly-123-1/single-process-matrix/"
                         "local__nfs40/destination?version=4.0&noresvport=true&uid=1001&gid=2002")

    def test_dxn_defaults_target_the_matrix_resources(self):
        result = subprocess.run(
            ["bash", "-ec", 'source tests/lab/common.sh; echo "$LAB_NFS40_DATA:$LAB_NFS40_EXPORT $LAB_DXN_S3_BUCKET"'],
            cwd=ROOT, env={"PATH": "/usr/bin:/bin"}, capture_output=True, text=True, check=True,
        )
        self.assertEqual(result.stdout.strip(), "10.128.135.141:/labenv-nfs deepsync-rs-nightly-dxn")

    def test_nightly_hdfs_identity_reaches_only_the_producer(self):
        workflow = (ROOT / ".github/workflows/nightly.yml").read_text()
        matrix = workflow.split("id: single_matrix", 1)[1].split("id: reconcile_matrix", 1)[0]
        key = "LAB_HDFS_EXPECTED_NAMENODE_PRINCIPALS"
        self.assertIn(f"{key}: ${{{{ secrets.{key} }}}}", matrix)
        self.assertEqual(workflow.count(f"secrets.{key}"), 1)
        command = textwrap.dedent(matrix.split("        run: |", 1)[1].split("      - name:", 1)[0])
        command = command.replace("/tmp/terrasync-lab-tests.lock", "fixture.lock")
        with tempfile.TemporaryDirectory() as directory:
            lab = pathlib.Path(directory) / "tests" / "lab"
            lab.mkdir(parents=True)
            shutil.copy2(LIFECYCLE_PATH, lab)
            # 保留真实的生产、收尾和发布边界，替换隧道与远端操作。
            for name, body in {
                "with-hdfs-tunnel.sh": 'exec "$@"',
                "run-single-process-matrix.sh": """
                    [[ "$LAB_HDFS_NAMESPACE_ANCHOR" == anchor && "$LAB_HDFS_BLOCK_POOL_ID" == pool ]]
                    echo "producer ${LAB_HDFS_EXPECTED_NAMENODE_PRINCIPALS-unset}"
                    echo "$1" > "$TS_SINGLE_CLAIM_FILE"
                """,
                "reconcile-single-process-matrix.sh": 'echo "$2 ${LAB_HDFS_EXPECTED_NAMENODE_PRINCIPALS-unset}"',
            }.items():
                script = lab / name
                script.write_text("#!/bin/bash\nset -eu\n" + body + "\n")
                script.chmod(0o700)
            for value in ("", "nn/a@EXAMPLE,nn/b@EXAMPLE"):
                with self.subTest(configured=bool(value)):
                    env = {key: value, "RUN_ID": "nightly-fixture", "LAB_DXN_S3_ENDPOINT": "fixture",
                           "LAB_DXN_S3_BUCKET": "fixture", "LAB_HDFS_NAMESPACE_ANCHOR": "anchor",
                           "LAB_HDFS_BLOCK_POOL_ID": "pool"}
                    result = subprocess.run(["bash", "-eu", "-c", command], cwd=directory, env=env,
                                            capture_output=True, text=True, check=True, timeout=10)
                    self.assertEqual(result.stdout.splitlines(), [
                        f"producer {value or 'unset'}", "--hdfs-tunnel unset", "--report-only unset",
                    ])

    def test_hdfs_run_root_preserves_nameservice_case(self):
        command = (
            'source tests/lab/common.sh; '
            'LAB_HDFS_LOCATION="hdfs://HdfsCluster/"; '
            'LAB_HDFS_ADMIN_USER="ci@EXAMPLE"; hdfs_run_root nightly-case'
        )
        result = subprocess.run(["bash", "-c", command], cwd=ROOT, capture_output=True, text=True, check=True)
        self.assertIn("@HdfsCluster/", result.stdout)

    def test_hdfs_defaults_use_the_kerberos_ha_nameservice(self):
        result = subprocess.run(
            ["bash", "-ec", "source tests/lab/common.sh; hdfs_run_root release-defaults"],
            cwd=ROOT, env={"PATH": "/usr/bin:/bin"}, capture_output=True, text=True, check=True,
        )
        self.assertEqual(
            result.stdout.strip(),
            "hdfs://terrasync-lab-ci%40HDFS.INTERNAL@hdfscluster/"
            "tmp/terrasync-nightly/terrasync-lab-ci/release-defaults/hdfs",
        )

MOCK_CARGO = """
import json, os, sys
if sys.argv[1] == "metadata":
    print(json.dumps({"target_directory": os.environ["MOCK_ROOT"] + "/target"}))
elif sys.argv[1] == "build":
    assert "LAB_CIFS_NIGHTLY_PASSWORD" not in os.environ
    assert "LAB_HDFS_EXPECTED_NAMENODE_PRINCIPALS" not in os.environ
    open(os.environ["MOCK_ROOT"] + "/built", "w").close()
else:
    raise AssertionError(sys.argv)
"""

MOCK_PYTHON = """
import os, sys
if len(sys.argv) > 1 and sys.argv[1].endswith("/s3_helper.py"):
    if os.environ.get("MOCK_MODE") == "versioned" and sys.argv[2] == "assert-unversioned":
        sys.exit(1)
    sys.exit(0)
os.execv(REAL_PYTHON, [REAL_PYTHON, *sys.argv[1:]])
"""

MOCK_GIT = """
import os, pathlib, sys
args = sys.argv[1:]
mode = os.environ.get("MOCK_MODE", "")
if args == ["rev-parse", "HEAD"]:
    print("a" * 40)
elif args == ["--no-optional-locks", "status", "--porcelain", "--untracked-files=all"]:
    if mode == "dirty" or (mode == "dirty_build" and (pathlib.Path(os.environ["MOCK_ROOT"]) / "built").exists()):
        print("?? untracked-source.rs")
else:
    raise AssertionError(args)
"""

MOCK_DRIVER = r"""
import json, os, pathlib, shutil, signal, sys, time
root = pathlib.Path(os.environ["MOCK_ROOT"])
mode = os.environ.get("MOCK_MODE", "")
args = sys.argv[1:]
receipt = pathlib.Path(os.environ["TS_SINGLE_CIFS_RECEIPT"])
run_id = os.environ["TS_SINGLE_MATRIX_RUN_ID"]

def record(event):
    with (root / "events").open("a") as handle:
        handle.write(json.dumps(event) + "\n")

def emit(phase, role, cause_class, write_outcome, cause=None):
    print("MATRIX_DIAGNOSTIC=" + json.dumps({
        "phase": phase, "role": role, "endpoint": "10.128.61.102" if role == "source" else "10.128.61.103",
        "class": cause_class, "operation": "Namespace", "provenance": "adapter_diagnostic" if cause else "typed",
        "cause": cause, "write_outcome": write_outcome,
    }), file=sys.stderr)

def diagnostic(phase, role, cause_class, write_outcome="not_indicated", cause=None):
    emit(phase, role, cause_class, write_outcome, cause)
    print("MATRIX_DIAGNOSTIC=" + json.dumps({"phase": "redact-this-password"}), file=sys.stderr)
    print("redact-this-password", file=sys.stderr)
    sys.exit(1)

def save(state):
    receipt.write_text(json.dumps(state))

if args[0] == "--delete-nfs40-run":
    assert args[2] == run_id and args[3] == str(os.getuid())
    if mode == "nfs_cleanup_worker":
        if os.fork() == 0:
            signal.signal(signal.SIGTERM, signal.SIG_IGN)
            (root / "ready").write_text(str(os.getpid()))
            while True:
                signal.pause()
        signal.pause()
    record(args)
    sys.exit(0)
if args[0] == "--delete-hdfs-run":
    record(args)
    if mode == "hdfs_cleanup_failure":
        print("HDFS_CLEANUP_FAILURE=PermissionDenied", file=sys.stderr)
        sys.exit(1)
    sys.exit(0)
elif len(args) == 3:
    action, actual_run, role = args
    assert actual_run == run_id
    record(args)
    if action == "--prepare-cifs-run":
        assert role == "source"
        save({"run_id": run_id, "scope": "mock-scope", "phase": "Prepared", "token": "b" * 32})
        sys.exit(0)
    state = json.loads(receipt.read_text())
    scope = root / "share" / state["scope"]
    marker = scope / ".owner"
    if action == "--claim-cifs-run":
        assert role == "source" and state["phase"] == "Prepared"
        state["phase"] = "Creating"
        save(state)
        if mode == "kill_scope_create":
            (root / "ready").touch()
            signal.pause()
        scope.mkdir(parents=True)
        if mode == "collision":
            (scope / "peer-data").write_text("foreign")
            diagnostic("create_scope", role, "Conflict")
        state["phase"] = "Created"
        save(state)
        if mode == "marker_denied":
            emit("create_scope", role, None, "acknowledged")
            diagnostic("create_marker", role, "PermissionDenied")
        marker.mkdir()
        if mode == "kill_claim":
            (root / "ready").touch()
            signal.pause()
        state["phase"] = "Claimed"
        save(state)
    elif action == "--verify-cifs-run":
        assert role == "destination" and marker.is_dir() and state["phase"] == "Claimed"
        if mode in ("inaccessible", "cleanup_worker"):
            diagnostic("observe_marker", role, "PermissionDenied")
        state["phase"] = "Ready"
        save(state)
    elif action in ("--delete-cifs-run", "--confirm-cifs-run"):
        if mode == "cleanup_failure" and role == "source":
            diagnostic("connect", role, "Connectivity")
        if state["phase"] == "Creating":
            diagnostic("check_ownership", role, "Conflict", "unknown", "OutcomeUnknown")
        if not scope.is_dir():
            sys.exit(0)
        assert action == "--delete-cifs-run"
        assert state["phase"] in ("Created", "Claimed", "Ready", "Finalizing", "FinalizingReady")
        if mode == "cleanup_marker_denied" and role == "source":
            diagnostic("observe_marker", role, "PermissionDenied")
        if mode == "cleanup_blocked_receipt" and role == "source":
            state["phase"] = "Blocked"
            save(state)
            sys.exit(137)
        if mode == "cleanup_peer_conflict":
            if role == "source":
                diagnostic("observe_marker", role, "Connectivity")
            diagnostic("check_ownership", role, "Conflict")
        data = scope / "single-process-matrix"
        if data.exists():
            assert state["phase"] in ("Ready", "FinalizingReady")
            shutil.rmtree(data)
        if state["phase"] == "Ready":
            state["phase"] = "FinalizingReady"
        elif state["phase"] != "FinalizingReady":
            state["phase"] = "Finalizing"
        save(state)
        if marker.exists():
            marker.rmdir()
            if mode == "kill_cleanup":
                (root / "ready").touch()
                signal.pause()
            if mode == "cleanup_worker" and role == "source":
                if os.fork() == 0:
                    signal.signal(signal.SIGTERM, signal.SIG_IGN)
                    (root / "ready").write_text(str(os.getpid()))
                    while True:
                        signal.pause()
                signal.pause()
            if mode == "lost_delete_ack" and role == "source":
                diagnostic("delete_marker", role, "Protocol", "unknown", "OutcomeUnknown")
        scope.rmdir()
    else:
        raise AssertionError(args)
else:
    source, source_role, source_path, destination, destination_role, destination_path, job = args
    record(args)
    if "cifs_fas2750" in (source, destination):
        assert json.loads(receipt.read_text())["phase"] == "Ready"
        report = json.loads((receipt.parent / "evidence" / "matrix.json").read_text())
        assert report["cifs"]["setup"] == "passed"
    if mode == "cancel" and destination == "cifs_fas2750":
        def stop(*_):
            record(["transfer-stopped"])
            sys.exit(1)
        signal.signal(signal.SIGTERM, stop)
        (root / "ready").touch()
        signal.pause()
    if mode == "pause_hdfs" and destination == "hdfs":
        (root / "ready").touch()
        signal.pause()
    if mode == "transfer_failure" and destination == "cifs_fas2750":
        diagnostic("Publish", destination_role, "Connectivity", "unknown")
    def payload(profile, role, path):
        if profile == "local":
            return pathlib.Path(path) / "payload.bin"
        if profile == "cifs_fas2750":
            return root / "storage" / profile / path / role / "payload.bin"
        return root / "storage" / f"{profile}-{role}" / path.replace(":", "_").lstrip("/") / "payload.bin"
    target = payload(destination, destination_role, destination_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(payload(source, source_role, source_path), target)
"""


@unittest.skipUnless(sys.platform.startswith("linux"), "lab runner uses Linux process and tool semantics")
class MatrixRunnerTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = pathlib.Path(temp.name)
        self.run_id = f"nightly-cifs-mock-{uuid.uuid4().hex}"
        self.lab_root = pathlib.Path("/tmp/deepsync-lab") / self.run_id
        self.addCleanup(shutil.rmtree, self.lab_root, ignore_errors=True)
        self.state = self.root / "state" / self.run_id
        self.report_path = self.state / "evidence" / "matrix.json"
        self.receipt = self.state / "cifs-receipt.json"
        self.install("bin/git", MOCK_GIT)
        self.install("bin/cargo", MOCK_CARGO)
        self.install("bin/python3", f"REAL_PYTHON = {sys.executable!r}\n" + MOCK_PYTHON)
        self.install("target/release/examples/single_process_matrix", MOCK_DRIVER)
        for name in ("core-site.xml", "hdfs-site.xml", "test.keytab"):
            (self.root / name).touch()
        self.env = {
            **os.environ,
            "PATH": f"{self.root / 'bin'}:{os.environ['PATH']}",
            "RUNNER_TEMP": str(self.root),
            "TS_SINGLE_STATE_ROOT": str(self.state.parent),
            "MOCK_ROOT": str(self.root),
            "TS_SINGLE_DEFER_CIFS": "false",
            "LAB_HDFS_LOCATION": "hdfs://hdfs-fixture/",
            "LAB_HDFS_EXPECTED_NAMENODE_PRINCIPALS": "nn/fixture@EXAMPLE",
            "LAB_HDFS_ADMIN_USER": "test",
            "LAB_HDFS_CONFIG_DIR": str(self.root),
            "LAB_HDFS_KEYTAB": str(self.root / "test.keytab"),
            "LAB_HDFS_BASE_PATH": "/tmp/hdfs-fixture",
            "LAB_S3_ACCESS_KEY": "mock",
            "LAB_S3_SECRET_KEY": "mock",
            "LAB_DXN_S3_ENDPOINT": "http://dxn-fixture",
            "LAB_DXN_S3_BUCKET": "dxn-fixture",
            "LAB_DXN_S3_ACCESS_KEY": "mock",
            "LAB_DXN_S3_SECRET_KEY": "mock",
            "LAB_CIFS_NIGHTLY_USERNAME": r"USMP_TEST\dsnightly",
            "LAB_CIFS_NIGHTLY_PASSWORD": "redact-this-password",
        }

    def install(self, name, program):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f"#!{sys.executable}\n" + program)
        path.chmod(0o700)

    def start(self, mode, *, reconcile=False, producer_outcome="", lifecycle_outcome="", finalizer_outcome="",
              reconcile_mode="--direct", lifecycle=False, actions_output=True):
        script = "reconcile-single-process-matrix.sh" if reconcile else "run-single-process-matrix.sh"
        arguments = [str(ROOT / "tests" / "lab" / script), self.run_id]
        env = {**self.env, "MOCK_MODE": mode}
        if reconcile:
            arguments = ["flock", "--no-fork", str(self.root / "lab.lock"), *arguments]
            outcomes = (producer_outcome, lifecycle_outcome, finalizer_outcome)
            if any(outcomes) or reconcile_mode != "--direct":
                arguments += [reconcile_mode, *outcomes]
        if lifecycle:
            arguments = ["flock", "--no-fork", str(self.root / "lab.lock"), str(LIFECYCLE_PATH), self.run_id]
            if actions_output:
                env["GITHUB_OUTPUT"] = str(self.root / "workflow-output")
            else:
                env.pop("GITHUB_OUTPUT", None)
        return subprocess.Popen(
            arguments,
            cwd=ROOT,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=True,
        )

    def finish(self, process):
        try:
            stdout, stderr = process.communicate(timeout=150)
        finally:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGKILL)
        self.assertNotIn("redact-this-password", stdout + stderr)
        self.assertTrue(self.report_path.exists(), stdout + stderr)
        report = json.loads(self.report_path.read_text())
        for path in self.report_path.parent.glob("*.json"):
            self.assertNotIn("redact-this-password", path.read_text())
        events_file = self.root / "events"
        events = [json.loads(line) for line in events_file.read_text().splitlines()] if events_file.exists() else []
        return report, events, stdout, stderr

    def run_mock(self, mode, *, reconcile=True):
        with self.start(mode) as producer:
            report, events, stdout, stderr = self.finish(producer)
        if not reconcile:
            return producer, report, events, stdout, stderr
        with self.start(mode, reconcile=True, producer_outcome="success" if producer.returncode == 0 else "failure") as process:
            report, events, reconcile_stdout, reconcile_stderr = self.finish(process)
        status = process if process.returncode else producer
        return status, report, events, stdout + reconcile_stdout, stderr + reconcile_stderr

    def test_64_cells_use_owned_paths_derived_from_cell_and_role(self):
        with self.start("", lifecycle=True) as process:
            report, events, stdout, stderr = self.finish(process)
        self.assertEqual(process.returncode, 0, stderr)
        self.assertIn("64 independent cells", stdout)
        self.assertEqual(report["phases"], {"execution": 0, "cleanup": 0})
        self.assertEqual((self.root / "workflow-output").read_text(), "state_created=true\nproducer_outcome=success\nfinalizer_outcome=success\nreconciled=true\n")
        self.assertEqual(report["initial_finalizer_outcome"], "success")
        load_validator().validate_report(report)
        self.assertEqual(report["cifs"]["run_id"], self.run_id)
        self.assertEqual(events[:3], [
            ["--prepare-cifs-run", self.run_id, "source"],
            ["--claim-cifs-run", self.run_id, "source"],
            ["--verify-cifs-run", self.run_id, "destination"],
        ])
        self.assertIn([
            "cifs_fas2750", "source", "cifs_fas2750__cifs_fas2750",
            "cifs_fas2750", "destination", "cifs_fas2750__cifs_fas2750",
            "matrix-copy-cifs_fas2750__cifs_fas2750",
        ], events)
        self.assertEqual([event[2] for event in events if event[0] == "--delete-cifs-run"], ["source", "destination"])
        self.assertEqual(sum(event[0] == "--delete-nfs40-run" for event in events), 1)
        hdfs_delete = [event for event in events if event[0] == "--delete-hdfs-run"]
        self.assertEqual(len(hdfs_delete), 1)
        self.assertLess(events.index(hdfs_delete[0]), next(i for i, event in enumerate(events) if event[0] == "--delete-cifs-run"))
        self.assertTrue(self.receipt.exists())
        self.assertFalse(self.lab_root.exists() and (self.lab_root / "single-process-matrix").exists())

    def test_deferred_cifs_runs_and_reconciles_without_cifs_credentials(self):
        self.env["TS_SINGLE_DEFER_CIFS"] = "true"
        del self.env["LAB_CIFS_NIGHTLY_USERNAME"]
        del self.env["LAB_CIFS_NIGHTLY_PASSWORD"]
        with self.start("", lifecycle=True) as process:
            report, _, stdout, stderr = self.finish(process)
        self.assertEqual(process.returncode, 0, stderr)
        self.assertIn("49 independent cells, deferred=cifs_fas2750", stdout)
        self.assertEqual(report["deferred_profiles"], ["cifs_fas2750"])
        load_validator().validate_report(report)
        self.assertFalse(self.receipt.exists())

    def test_legacy_credentials_do_not_satisfy_the_full_gate(self):
        self.env["LAB_CIFS_USERNAME"] = self.env.pop("LAB_CIFS_NIGHTLY_USERNAME")
        self.env["LAB_CIFS_PASSWORD"] = self.env.pop("LAB_CIFS_NIGHTLY_PASSWORD")
        process, report, events, _, stderr = self.run_mock("", reconcile=False)
        self.assertNotEqual(process.returncode, 0)
        self.assertIn("LAB_CIFS_NIGHTLY_USERNAME is required", stderr)
        self.assertEqual(report["status"], "incomplete")
        self.assertEqual(report["cifs"]["setup"], "not_attempted")
        self.assertEqual(events, [])

    def test_dirty_checkout_is_rejected_before_remote_operations(self):
        process, report, events, _, stderr = self.run_mock("dirty", reconcile=False)
        self.assertNotEqual(process.returncode, 0)
        self.assertIn("clean source checkout", stderr)
        self.assertEqual(report["source_state"], "dirty")
        self.assertIsNone(report["exact_commit"])
        self.assertEqual(events, [])

    def test_source_change_during_build_clears_exact_commit_before_claim(self):
        process, report, events, _, stderr = self.run_mock("dirty_build", reconcile=False)
        self.assertNotEqual(process.returncode, 0)
        self.assertIn("source changed during the build", stderr)
        self.assertEqual(report["source_state"], "dirty")
        self.assertIsNone(report["exact_commit"])
        self.assertEqual(events, [])

    def test_collision_grants_no_delete_authority(self):
        process, report, events, _, stderr = self.run_mock("collision")
        self.assertNotEqual(process.returncode, 0)
        self.assertIn("Conflict", stderr)
        self.assertEqual(report["status"], "incomplete")
        self.assertEqual(report["cifs"]["setup"], "failed")
        self.assertEqual(report["cleanup"]["cifs"], "failed")
        self.assertEqual((self.root / "share/mock-scope/peer-data").read_text(), "foreign")
        self.assertEqual([event[0] for event in events], [
            "--prepare-cifs-run", "--claim-cifs-run", "--delete-cifs-run", "--delete-cifs-run",
        ])

    def test_inaccessible_second_endpoint_rejects_cells_and_preserves_diagnostic(self):
        _, report, _, _, stderr = self.run_mock("inaccessible")
        self.assertIn("PermissionDenied", stderr)
        self.assertEqual(report["cifs"]["setup"], "failed")
        self.assertEqual(report["cells"], [])
        self.assertEqual(report["cifs"]["cleanup"], {"source": "passed", "destination": "passed"})
        diagnostic = next(op["diagnostics"][0] for op in report["operations"] if op["operation"] == "cifs.verify.destination")
        self.assertEqual(
            (diagnostic["endpoint"], diagnostic["phase"], diagnostic["class"], diagnostic["write_outcome"]),
            ("10.128.61.103", "observe_marker", "PermissionDenied", "not_indicated"),
        )

    def test_marker_failure_preserves_the_acknowledged_scope_create(self):
        _, report, _, _, stderr = self.run_mock("marker_denied")
        self.assertIn("PermissionDenied", stderr)
        claim = next(op for op in report["operations"] if op["operation"] == "cifs.claim.source")
        self.assertEqual((claim["status"], claim["cause"], claim["write_outcome"]),
                         ("failed", "PermissionDenied", "acknowledged"))
        self.assertEqual(
            [(item["phase"], item["write_outcome"]) for item in claim["diagnostics"]],
            [("create_scope", "acknowledged"), ("create_marker", "not_indicated")],
        )
        self.assertEqual(report["cleanup"]["cifs"], "passed")

    def test_failed_wrapper_finalizer_survives_argumentless_manual_recovery(self):
        with self.start("cleanup_failure", lifecycle=True, actions_output=False) as process:
            report, _, _, stderr = self.finish(process)
        self.assertEqual(process.returncode, 1, stderr)
        self.assertIn("Connectivity", stderr)
        self.assertEqual(report["cifs"]["cleanup"], {"source": "failed", "destination": "passed"})
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["phases"], {"execution": 0, "cleanup": 1})
        run_path = self.state / "run.json"
        initial = json.loads(run_path.read_text())

        with self.start("", reconcile=True) as retry:
            report, events, stdout, stderr = self.finish(retry)
        self.assertEqual(retry.returncode, 0, stderr)
        self.assertEqual(report["cleanup"], {"hdfs": "passed", "s3_dxn": "passed", "cifs": "passed"})
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["phases"], {"execution": 0, "cleanup": 1})
        for state in (initial, json.loads(run_path.read_text()), report):
            self.assertEqual(state["producer_outcome"], "success")
            self.assertEqual(state["initial_finalizer_outcome"], "failure")
        self.assertNotIn("independent cells", stdout)
        with self.assertRaisesRegex(ValueError, "matrix run must be completed"):
            load_validator().validate_report(report)
        attempts = [op for op in report["operations"] if op["operation"] == "cifs.delete.source"]
        self.assertEqual([op["status"] for op in attempts], ["failed", "failed", "passed"])
        self.assertEqual(attempts[0]["write_outcome"], "not_indicated")
        self.assertEqual(sum(event[0] == "--delete-hdfs-run" for event in events), 1)
        self.assertTrue(self.receipt.exists())

    def test_cancelled_recovery_preserves_original_phase_outcomes(self):
        self.run_mock("inaccessible", reconcile=False)
        outcomes = {"producer_outcome": "failure", "lifecycle_outcome": "failure", "initial_finalizer_outcome": "failure"}
        with self.start("", reconcile=True, reconcile_mode="--report-only", producer_outcome="failure",
                        lifecycle_outcome="failure", finalizer_outcome="failure") as record:
            report, _, _, stderr = self.finish(record)
        self.assertEqual(record.returncode, 0, stderr)
        self.assertEqual(report["status"], "incomplete")
        self.assertEqual({key: report[key] for key in outcomes}, outcomes)

        with self.start("kill_cleanup", reconcile=True) as cancelled:
            self.stop_when_ready(cancelled, signal.SIGTERM)
        self.assertEqual(cancelled.returncode, 143)
        after_cancel = json.loads(self.report_path.read_text())
        durable_after_cancel = json.loads((self.state / "run.json").read_text())

        with self.start("", reconcile=True) as retry:
            report, _, _, stderr = self.finish(retry)
        self.assertEqual(retry.returncode, 0, stderr)
        self.assertEqual(report["cleanup"]["cifs"], "passed")
        self.assertEqual(durable_after_cancel["workflow_outcome"], "cancelled")
        for published in (after_cancel, report):
            self.assertEqual(published["status"], "cancelled")
        for state in (after_cancel, durable_after_cancel, report):
            self.assertEqual({key: state[key] for key in outcomes}, outcomes)

    def test_failed_producer_hdfs_cleanup_is_never_retried_by_reconciliation(self):
        with self.start("hdfs_cleanup_failure", lifecycle=True) as producer:
            report, events, _, stderr = self.finish(producer)
        self.assertNotEqual(producer.returncode, 0)
        self.assertIn("hdfs.delete failed: PermissionDenied", stderr)
        self.assertEqual(report["phases"], {"execution": 0, "cleanup": 1})
        self.assertEqual(report["cleanup"], {"hdfs": "failed", "s3_dxn": "passed", "cifs": "passed"})
        self.assertEqual(sum(event[0] == "--delete-hdfs-run" for event in events), 1)
        with self.start("", reconcile=True) as retry:
            report, events, _, _ = self.finish(retry)
        self.assertEqual(report["cleanup"]["hdfs"], "failed")
        self.assertEqual(sum(event[0] == "--delete-hdfs-run" for event in events), 1)

    def test_crash_after_hdfs_was_touched_only_recovers_cifs_and_dxn(self):
        with self.start("pause_hdfs") as producer:
            self.stop_when_ready(producer, signal.SIGKILL)
        with self.start("", reconcile=True, producer_outcome="cancelled") as retry:
            report, events, _, _ = self.finish(retry)
        self.assertEqual(retry.returncode, 0)
        self.assertEqual(report["status"], "cancelled")
        self.assertEqual(report["phases"], {"execution": None, "cleanup": None})
        self.assertEqual(report["cleanup"], {"hdfs": "unknown", "s3_dxn": "passed", "cifs": "passed"})
        self.assertNotIn("--delete-hdfs-run", [event[0] for event in events])

    def test_recovery_rechecks_dxn_versioning_before_any_mutation(self):
        with self.start("pause_hdfs") as producer:
            self.stop_when_ready(producer, signal.SIGKILL)
        with self.start("versioned", reconcile=True, producer_outcome="cancelled") as retry:
            report, _, _, stderr = self.finish(retry)
        self.assertNotEqual(retry.returncode, 0, stderr)
        attempts = {op["operation"]: op["status"] for op in report["operations"]}
        self.assertEqual(attempts["dxn.recheck"], "failed")
        self.assertTrue(attempts.keys().isdisjoint({"dxn.abort", "dxn.delete"}))
        self.assertEqual(report["cleanup"]["s3_dxn"], "failed")

    def test_graceful_cancel_after_hdfs_was_touched_cleans_up_in_producer(self):
        with self.start("pause_hdfs", lifecycle=True) as producer:
            self.stop_when_ready(producer, signal.SIGTERM)
        self.assertEqual(producer.returncode, 143)
        with self.start("", reconcile=True, producer_outcome="cancelled") as retry:
            report, events, _, _ = self.finish(retry)
        self.assertEqual(retry.returncode, 0)
        self.assertEqual(report["phases"], {"execution": 143, "cleanup": None})
        self.assertEqual(report["status"], "cancelled")
        self.assertEqual(report["cleanup"], {"hdfs": "passed", "s3_dxn": "passed", "cifs": "passed"})
        self.assertEqual(sum(event[0] == "--delete-hdfs-run" for event in events), 1)

    def test_missing_receipt_blocks_reconciliation_with_a_claim_in_evidence(self):
        self.run_mock("inaccessible", reconcile=False)
        self.receipt.unlink()
        with self.start("", reconcile=True, producer_outcome="failure") as process:
            report, events, _, stderr = self.finish(process)
        self.assertNotEqual(process.returncode, 0)
        self.assertIn("requires the private receipt", stderr)
        self.assertEqual(report["cleanup"]["cifs"], "not_attempted")
        self.assertNotIn("--delete-cifs-run", [event[0] for event in events])

    def test_peer_cleanup_rechecks_source_after_lost_delete_ack(self):
        self.run_mock("inaccessible", reconcile=False)
        with self.start("lost_delete_ack", reconcile=True, producer_outcome="failure") as process:
            report, events, _, stderr = self.finish(process)
        self.assertEqual(process.returncode, 0, stderr)
        self.assertEqual(report["cleanup"]["cifs"], "passed")
        source = [op for op in report["operations"] if op["operation"] == "cifs.delete.source"]
        self.assertEqual([op["status"] for op in source], ["failed", "passed"])
        self.assertEqual(source[0]["write_outcome"], "unknown")
        self.assertEqual(source[0]["cause"], "Protocol")
        self.assertEqual(source[0]["diagnostics"][0]["cause"], "OutcomeUnknown")
        self.assertEqual(events[-1], ["--confirm-cifs-run", self.run_id, "source"])

    def assert_cleanup_blocked(self, failure, attempted):
        with self.start("cancel") as producer:
            self.stop_when_ready(producer, signal.SIGTERM)
        scope = self.root / "share/mock-scope"
        sentinel = scope / "single-process-matrix/sentinel"
        sentinel.parent.mkdir()
        sentinel.write_text("inspect")
        for mode in (failure, ""):
            with self.start(mode, reconcile=True) as process:
                report, events, _, stderr = self.finish(process)
            self.assertNotEqual(process.returncode, 0, stderr)
            self.assertEqual(report["cifs"]["cleanup"], {
                role: "failed" if role in attempted else "not_attempted" for role in ("source", "destination")
            })
            self.assertEqual(
                [event for event in events if event[0] in ("--delete-cifs-run", "--confirm-cifs-run")],
                [["--delete-cifs-run", self.run_id, role] for role in attempted],
            )
            self.assertEqual(sentinel.read_text(), "inspect")
            self.assertTrue((scope / ".owner").is_dir())
            self.assertTrue((self.state / "driver").exists())

    def test_denied_cleanup_observation_preserves_both_endpoints_across_retries(self):
        self.assert_cleanup_blocked("cleanup_marker_denied", ["source"])

    def test_peer_ownership_conflict_after_disconnect_blocks_source_retry(self):
        self.assert_cleanup_blocked("cleanup_peer_conflict", ["source", "destination"])

    def test_blocked_receipt_stops_cleanup_even_if_driver_diagnostics_were_lost(self):
        self.assert_cleanup_blocked("cleanup_blocked_receipt", ["source"])

    def test_failed_transfer_carries_phase_and_unknown_write_to_evidence(self):
        with self.start("transfer_failure", lifecycle=True) as process:
            report, _, _, stderr = self.finish(process)
        self.assertEqual(report["producer_outcome"], "failure")
        self.assertEqual(report["initial_finalizer_outcome"], "success")
        self.assertEqual(report["phases"]["cleanup"], 0)
        self.assertNotEqual(process.returncode, 0, stderr)
        self.assertEqual(report["status"], "failed", stderr)
        self.assertEqual(report["phases"]["execution"], 1)
        operation = next(op for op in report["operations"] if op["operation"] == "local__cifs_fas2750.copy")
        self.assertEqual(operation["write_outcome"], "unknown")
        self.assertEqual(operation["diagnostics"][0]["phase"], "Publish")
        cell = next(item for item in report["cells"] if item["gate_id"] == "TS-SINGLE/local__cifs_fas2750")
        self.assertEqual(cell["outcome"], "failed")
        self.assertIsNone(cell["readback_sha256"])

    def stop_when_ready(self, process, sig):
        deadline = time.monotonic() + 20
        try:
            while not (self.root / "ready").exists():
                self.assertIsNone(process.poll())
                self.assertLess(time.monotonic(), deadline)
                time.sleep(0.01)
            if sig == signal.SIGKILL:
                os.killpg(process.pid, sig)
            else:
                process.send_signal(sig)
            process.communicate(timeout=10)
        finally:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGKILL)

    def test_graceful_cancel_reaps_active_transfer_before_reconciliation(self):
        with self.start("cancel", lifecycle=True) as producer:
            self.stop_when_ready(producer, signal.SIGTERM)
        self.assertEqual(producer.returncode, 143)
        self.assertEqual((self.root / "workflow-output").read_text(), "state_created=true\nproducer_outcome=cancelled\n")
        with self.start("", reconcile=True, producer_outcome="cancelled") as process:
            report, events, _, stderr = self.finish(process)
        self.assertEqual(process.returncode, 0, stderr)
        self.assertEqual(report["status"], "cancelled")
        self.assertEqual(report["cleanup"]["cifs"], "passed")
        transfer = next(op for op in report["operations"] if op["operation"] == "local__cifs_fas2750.copy")
        self.assertEqual((transfer["status"], transfer["cause"], transfer["write_outcome"]), ("failed", "Cancelled", "unknown"))
        self.assertLess(events.index(["transfer-stopped"]), next(i for i, event in enumerate(events) if event[0] == "--delete-cifs-run"))

    def test_nfs_cancel_reaps_worker_and_preserves_receipt(self):
        with self.start("inaccessible") as producer:
            self.finish(producer)
        receipt = self.state / "nfs40.mount"
        subprocess.run(
            ["bash", "-ec", 'source tests/lab/single-process-matrix-common.sh; matrix_paths "$1"; '
             'printf "%s" "$nfs40_mount" >"$state_root/nfs40.mount"', "_", self.run_id],
            cwd=ROOT, env=self.env, check=True,
        )
        with self.start("nfs_cleanup_worker", reconcile=True, producer_outcome="failure") as process:
            self.stop_when_ready(process, signal.SIGTERM)
        self.assertEqual(process.returncode, 143)
        self.assertFalse(pathlib.Path(f"/proc/{int((self.root / 'ready').read_text())}").exists())
        self.assertTrue(receipt.exists())
        self.assertTrue((self.state / "driver").exists())
        subprocess.run(["flock", "--nonblock", str(self.state / "run.lock"), "true"], check=True)

    def test_lifecycle_keeps_locks_until_cancelled_cleanup_workers_exit(self):
        with self.start("cleanup_worker", lifecycle=True) as process:
            deadline = time.monotonic() + 15
            ready = self.root / "ready"
            while not (ready.exists() and ready.stat().st_size):
                self.assertIsNone(process.poll())
                self.assertLess(time.monotonic(), deadline)
                time.sleep(0.01)
            worker = int(ready.read_text())
            process.send_signal(signal.SIGTERM)
            for lock in (self.root / "lab.lock", self.state / "run.lock"):
                probe = subprocess.run(["flock", "--nonblock", str(lock), "true"], check=False)
                self.assertEqual(probe.returncode, 1)
            report, events, _, _ = self.finish(process)
        self.assertEqual(process.returncode, 143)
        self.assertFalse(pathlib.Path(f"/proc/{worker}").exists())
        self.assertEqual(report["status"], "cancelled")
        self.assertEqual(report["initial_finalizer_outcome"], "cancelled")
        self.assertNotIn("lifecycle_outcome", report)
        self.assertEqual([event[2] for event in events if event[0] == "--delete-cifs-run"], ["source"])
        self.assertEqual(report["cifs"]["cleanup"], {"source": "failed", "destination": "not_attempted"})

    def test_expired_operation_reaps_its_term_resistant_worker(self):
        worker_path = self.root / "worker"
        worker = textwrap.dedent("""\
            import os, pathlib, signal, sys
            if os.fork() == 0:
                signal.signal(signal.SIGTERM, signal.SIG_IGN)
                pathlib.Path(sys.argv[1]).write_text(str(os.getpid()))
                while True:
                    signal.pause()
            signal.pause()
            """)
        result = subprocess.run(
            [sys.executable, str(OPERATION_PATH), str(os.getpid()), "1s", "1",
             sys.executable, "-c", worker, str(worker_path)],
            check=False, timeout=8,
        )
        self.assertEqual(result.returncode, 137)
        self.assertFalse(pathlib.Path(f"/proc/{worker_path.read_text()}").exists())

    def test_kill_during_claim_recovers_from_durable_receipt_after_runtime_loss(self):
        with self.start("kill_claim", lifecycle=True) as producer:
            self.stop_when_ready(producer, signal.SIGKILL)
        self.assertEqual((self.root / "workflow-output").read_text(), "state_created=true\n")
        self.assertTrue(self.receipt.exists())
        shutil.rmtree(self.lab_root)
        with self.start("", reconcile=True, producer_outcome="cancelled") as process:
            report, _, _, stderr = self.finish(process)
        self.assertEqual(process.returncode, 0, stderr)
        self.assertEqual(report["status"], "cancelled")
        self.assertEqual(report["cells"], [])
        self.assertEqual(report["cifs"]["setup"], "interrupted")
        self.assertEqual(report["cleanup"]["cifs"], "passed")
        self.assertFalse((self.root / "share/mock-scope").exists())
        claim = next(op for op in report["operations"] if op["operation"] == "cifs.claim.source")
        self.assertEqual(claim["write_outcome"], "unknown")

    def test_unconfirmed_scope_create_keeps_driver_and_can_never_pass_by_absence(self):
        with self.start("kill_scope_create") as producer:
            self.stop_when_ready(producer, signal.SIGKILL)
        scope = self.root / "share" / "mock-scope"
        self.assertFalse(scope.exists())
        for late_commit in (False, True):
            if late_commit:
                scope.mkdir(parents=True)
            with self.start("", reconcile=True, producer_outcome="cancelled") as process:
                report, _, _, stderr = self.finish(process)
            self.assertNotEqual(process.returncode, 0, stderr)
            self.assertEqual(report["cifs"]["cleanup"], {"source": "failed", "destination": "failed"})
            self.assertTrue(self.receipt.exists())
            self.assertTrue((self.state / "driver").exists())
            self.assertEqual(scope.exists(), late_commit)
            deletes = [op for op in report["operations"] if op["operation"].startswith("cifs.delete.")]
            self.assertTrue(deletes and all(op["write_outcome"] == "unknown" for op in deletes))

    def test_report_only_finalizes_interrupted_operations_without_remote_calls(self):
        with self.start("kill_claim") as producer:
            self.stop_when_ready(producer, signal.SIGKILL)
        self.env["RUNNER_TEMP"] = str(self.root / "unavailable-runner-temp")
        with self.start("", reconcile=True, producer_outcome="cancelled", reconcile_mode="--report-only") as process:
            report, events, _, stderr = self.finish(process)
        self.assertEqual(process.returncode, 0, stderr)
        self.assertEqual(report["status"], "cancelled")
        self.assertEqual(report["cifs"]["setup"], "interrupted")
        self.assertEqual(report["cleanup"]["cifs"], "not_attempted")
        self.assertEqual([event[0] for event in events], ["--prepare-cifs-run", "--claim-cifs-run"])

    def test_kill_after_marker_delete_preserves_the_interrupted_attempt_and_retries(self):
        self.run_mock("inaccessible", reconcile=False)
        with self.start("kill_cleanup", reconcile=True, producer_outcome="failure") as interrupted:
            self.stop_when_ready(interrupted, signal.SIGKILL)
        self.assertEqual(json.loads(self.receipt.read_text())["phase"], "Finalizing")
        with self.start("", reconcile=True) as process:
            report, _, _, stderr = self.finish(process)
        self.assertEqual(process.returncode, 0, stderr)
        self.assertEqual(report["status"], "incomplete")
        self.assertEqual(report["cleanup"]["cifs"], "passed")
        attempts = [op for op in report["operations"] if op["operation"] == "cifs.delete.source"]
        self.assertEqual([op["status"] for op in attempts], ["interrupted", "passed"])


if __name__ == "__main__":
    unittest.main()
