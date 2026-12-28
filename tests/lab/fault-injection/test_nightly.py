import unittest
from unittest.mock import patch
import nightly as n


class Contracts(unittest.TestCase):
    def test_inventory(self):
        cases = list(n.matrix())
        self.assertEqual(156, len({str(c) for c in cases}))
        for phase in n.PHASES:
            rows = [c for c in cases if c["phase"] == phase]
            self.assertTrue({"normal", "business-loss", "management-loss", "cluster-power"}
                            <= {c["fault"] for c in rows})
            self.assertEqual(9, sum(c["fault"] == "node-power" for c in rows))
        for c in n.engine.load_cases():
            self.assertEqual("nightly", c.gate)
            self.assertEqual([], n.engine.validate_structure(c))

    def test_invalid_observations(self):
        case = next(n.matrix())
        report = dict(execution="x", errors=[], error_count=0)
        data = dict(case=case, client="smb-rs", execution="x", expected_errors=[],
                    callback=report, ch_report=report, expected_rows=["a"], ch_rows=["a"],
                    committed=True, premature_commit=False, premature_delete=False, checkpoint=1)
        n.verify(case, data)
        for change in [dict(callback=dict(report, error_count=1)), dict(ch_rows=["a","a"]),
                       dict(ch_report={}), dict(checkpoint=2), dict(client="mount"),
                       dict(callback=dict(report, errors=[{"path":"a"}]))]:
            with self.assertRaises(ValueError):
                n.verify(case, {**data, **change})

    def test_restore_after_timeout(self):
        with n.tempfile.TemporaryDirectory() as work, patch.object(n.engine, "EVIDENCE_ROOT", n.Path(work)), \
             patch("nightly.subprocess.run") as run:
            run.side_effect = [n.subprocess.CompletedProcess([], 0, '{"isolated":true,"watchdog_armed":true}'),
                               n.subprocess.TimeoutExpired([], 1),
                               n.subprocess.CompletedProcess([], 0, '{"healthy":false}')]
            with self.assertRaises(RuntimeError):
                n.isolated("driver", next(n.matrix()))
            self.assertEqual("restore", run.call_args.args[0][1])

    def test_power_evidence(self):
        case = dict(phase="scan.full", path="smb-rs->local", fault="cluster-power")
        report = dict(execution="new", errors=[], error_count=0)
        before = dict(job_id="job", execution="old", progress=0.4, exit_observed=True,
                      exit_ms=1, snapshot_ms=2, generation_before=5, generation_at_snapshot=5,
                      delete_detection_started=False, checkpoint=1, durable_rows=1)
        data = dict(case=case, client="smb-rs", execution="new", job_id="job",
                    callback=report, ch_report=report, expected_errors=[], expected_rows=["a"],
                    ch_rows=["a"], committed=True, premature_commit=False, premature_delete=False,
                    checkpoint=1, injected="cluster-power", hits=1, progress=0.4, offline=[0,1,2],
                    rerun=True, resume_ms=3, interruption=before)
        n.verify(case, data)
        for change in [dict(execution="new"), dict(delete_detection_started=True),
                       dict(generation_at_snapshot=6), dict(snapshot_ms=3), dict(checkpoint=2)]:
            with self.assertRaises(ValueError):
                n.verify(case, dict(data, interruption={**before, **change}))
        del data["interruption"]
        with self.assertRaises(KeyError):
            n.verify(case, data)

    def test_independent_budgets(self):
        data = dict(injected_ms=0, detected_ms=30000, recovered_or_stopped_ms=33000)
        n.verify_timing(data, 30000, 3000)
        for change in [dict(detected_ms=30001), dict(recovered_or_stopped_ms=33001),
                       dict(recovered_or_stopped_ms=1)]:
            with self.assertRaises(ValueError):
                n.verify_timing({**data, **change}, 30000, 3000)

    def test_multipart_inventory(self):
        spec = next(c.raw for c in n.engine.load_cases() if "CIFS_S3" in c.id)
        case = dict(manifest=spec)
        data = dict(id=spec["id"], checks={k: True for k in spec["keywords"]["verify"]},
                    CompleteMultipartUpload_503=1, list_operation="ListMultipartUploads",
                    run_prefix="run/")
        page = dict(Prefix="run/", Uploads=[], IsTruncated=False)
        first = dict(page, IsTruncated=True, NextKeyMarker="run/a", NextUploadIdMarker="id")
        last = dict(page, KeyMarker="run/a", UploadIdMarker="id")
        n.verify(case, dict(data, upload_pages=[first, last]))
        for pages in [[], [first], [first, page], [dict(page, Prefix="wrong/")],
                      [first, dict(last, Uploads=["retry-id"])]]:
            with self.assertRaises(ValueError):
                n.verify(case, dict(data, upload_pages=pages))

    def test_deadline_reaps_workload(self):
        import time
        from types import SimpleNamespace
        steps = [dict(name="slow", kind="spawn", command=["sleep","10"]),
                 dict(kind="expect-exit", spawn="slow", expect=dict(within="30s"))]
        with n.tempfile.TemporaryDirectory() as work:
            start = time.monotonic()
            results = n.engine.execute_steps(SimpleNamespace(steps=steps), {"WORK_DIR":work},
                                             n.Path(work), start + 0.2)
            self.assertEqual("failed", results[-1]["status"])
            self.assertEqual(2, len(results))
            self.assertIn("SIGKILL", results[1]["detail"])
            self.assertLess(time.monotonic() - start, 3)

    def test_remote_requires_http(self):
        import remote_callback as rc
        success = dict(job_id="two", is_final=True, diagnostics_complete=True,
                       task_error_count=0, detail=dict(error_count=0), callback_identity={"round_id":2, "attempt_id":"a"})
        rc.verify([success], "one", "two", False)
        with self.assertRaises(KeyError):
            rc.verify([], "one", "two", False)
        with self.assertRaises(KeyError):
            rc.verify([success], "one", "two", True)
        with self.assertRaises(ValueError):
            rc.verify([dict(success, task_error_count=1)], "one", "two", False)

    def test_receiver_and_hook(self):
        import remote_callback as rc
        import urllib.request
        with n.tempfile.TemporaryDirectory() as work:
            path = n.Path(work)
            with rc.capture(path) as port:
                body = dict(job_id="second", is_final=True, diagnostics_complete=True,
                            task_error_count=0, detail=dict(error_count=0),
                            callback_identity=dict(round_id="r",attempt_id="a"))
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/callback",
                                            n.json.dumps(body).encode(), timeout=2) as response:
                    self.assertEqual(204, response.status)
            result = n.engine.run_hook("verify-remote-callback",
                                       dict(first="first",second="second",partition=False),
                                       path, {"WORK_DIR":work}, 5, "hook.log")
            self.assertEqual("passed", result["status"], result)

    def test_cleanup_failure_in_verdict(self):
        case = next(c for c in n.engine.load_cases() if c.id == "MT_DSET-ANY-0001")
        with n.tempfile.TemporaryDirectory() as work, patch("builtins.print"), \
             patch.object(n.engine, "EVIDENCE_ROOT", n.Path(work)), \
             patch.object(n.engine, "execute_steps", return_value=[]), \
             patch.object(n.engine, "execute_checks", return_value=[]), \
             patch.object(n.engine, "run_cleanup", return_value=[dict(status="failed")]):
            self.assertEqual(n.engine.run_case(case, {}), 1)
            verdict = n.json.loads(next(n.Path(work).rglob("verdict.json")).read_text())
            self.assertEqual(verdict["status"], "failed")
            self.assertEqual(verdict["cleanup"], [dict(status="failed")])

    def test_quic_timestamp_required(self):
        with n.tempfile.TemporaryDirectory() as work:
            path = n.Path(work)
            (path / "sender").write_text("Error: QUIC connection closed\n")
            (path / "measurements.json").write_text('{"inject_epoch": 0}')
            args = dict(sender_log=str(path/"sender"), transport_log=str(path/"transport"))
            for seconds, status in [("", "failed"), ("30", "passed"), ("31", "failed")]:
                timestamp = f"1970-01-01T00:00:{seconds}Z" if seconds else ""
                (path / "transport").write_text(f"{timestamp} transport::quic connection lost")
                result = n.engine.run_hook("verify-fault-detection", args, path, {}, 5, "check.log")
                self.assertEqual(status, result["status"], result)
