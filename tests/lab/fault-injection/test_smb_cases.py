"""Inventory, fixture and isolated driver contracts. No external lab access."""
import collections
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import nightly
from fixtures.smb_tree import prepare

ROOT = Path(__file__).resolve().parent


class Catalog(unittest.TestCase):
    def test_inventory(self):
        all_cases = nightly.engine.load_cases()
        cases = [c for c in all_cases if "scenario" in c.raw]
        self.assertEqual(len({c.id for c in all_cases}), 165)
        self.assertEqual(len(cases), 156)
        counts = collections.Counter(c.keywords["phase"] for c in cases)
        for phase in nightly.PHASES:
            self.assertEqual(counts[phase], 16 if phase.startswith("scan.") else 36)
        for c in cases:
            self.assertEqual(c.gate, "nightly")
            self.assertEqual(c.keywords["dataset"][-1], "D6")
            self.assertEqual("D2" in c.keywords["dataset"], c.keywords["phase"].endswith("incremental"))
            self.assertEqual(c.dataset == "D3", c.keywords["phase"] == "migrate.resume")
            self.assertTrue({"callback-payload", "callback-error-count", "ch-rows"} <= set(c.keywords["verify"]))
        report = json.loads(subprocess.check_output([sys.executable, ROOT/"coverage.py", "--json"]))
        self.assertEqual(report["by_type"], {"FT": 12, "FI": 152, "MT": 1})
        self.assertNotIn("FT_STD", str(report["matrix"]["phase_x_protocol_path"]))

    def test_explicit_transfer_mode(self):
        for c in nightly.engine.load_cases():
            if "scenario" not in c.raw:
                continue
            scenario = c.raw["scenario"]
            start, = [step for step in c.steps if step["name"] == "start"]
            if scenario["phase"].endswith(".incremental"):
                baseline, = [step for step in c.steps if step["name"] == "commit-baseline"]
                self.assertEqual(baseline, {**{k: v for k, v in start.items() if k != "phase"},
                                             "name": "commit-baseline"})
            if scenario["phase"].startswith("scan."):
                self.assertEqual(start["resume"], scenario["phase"] == "scan.resume")
                continue
            expected = ("checkpoint" if scenario["path"].endswith("smb-rs")
                        or scenario["phase"] == "migrate.resume" else "direct")
            self.assertIs(start["delete_target"], False)
            self.assertEqual(start["transfer_mode"], expected, c.id)

    def test_resume_requires_durable_partial_file(self):
        case = next(c for c in nightly.matrix() if c["phase"] == "migrate.resume" and c["fault"] == "normal")
        for size, name in [(1, "large file.bin"), (96 * 1024**2, "large file.bin"),
                           (64 * 1024**2, "wrong.bin")]:
            with self.assertRaisesRegex(ValueError, "durable prefix"):
                nightly.verify(case, dict(case=case, client="smb-rs", resume_started=True,
                                         checkpoint_before=size, checkpoint_file="SMB 专项/" + name))

    def test_numbered_selection(self):
        cases = nightly.engine.load_cases()
        for key, fault in [("FT_STD-FSCAN_CIFS-0001", "normal"),
                           ("FI_NET-CSCAN_CIFS-0002", "management-loss"),
                           ("FI_PWR-ISYNC_CIFS_LOC-0010", "cluster-power"),
                           ("FI_PWR-FSCAN_CIFS-0009", "node-power")]:
            case, = nightly.engine.select(cases, key)
            self.assertEqual(case.raw["scenario"]["fault"], fault)
        case.raw["checks"].clear()
        self.assertTrue(nightly.engine.validate_structure(case))

    def test_combined_fixture(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work) / "dataset"
            datasets = ["D1", "D2", "D6"]
            digest = prepare(root, datasets)
            self.assertEqual(digest, prepare(root, datasets, verify=True))
            spec = json.loads((root / "manifest.json").read_text())
            self.assertEqual(len(spec["changes"]), 5)
            before, after = spec["baseline"]["files"], spec["after"]["files"]
            self.assertEqual(before["root-file003"]["size"], after["root-file003"]["size"])
            self.assertNotEqual(before["root-file003"]["sha256"], after["root-file003"]["sha256"])
            self.assertNotIn("root-file001", after)
            self.assertEqual(before["root-file002"], after["dir001/renamed.txt"])
            target = nightly.expected_target(spec)
            self.assertEqual(set(target) - set(after), {"root-file001", "root-file002"})
            for path in target:
                self.assertEqual(target[path], (after if path in after else before)[path]["sha256"])
            self.assertIn("SMB 专项/空目录", spec["after"]["dirs"])
            (root / "after/SMB 专项/empty.bin").write_bytes(b"x")
            with self.assertRaises(ValueError):
                prepare(root, datasets, verify=True)

    def test_isolated_contract(self):
        case, = nightly.engine.select(nightly.engine.load_cases(), "FT_STD-CSYNC_CIFS_LOC-0001")
        with tempfile.TemporaryDirectory() as work:
            driver = Path(work) / "driver"
            driver.write_text('''#!/usr/bin/env python3
import json, sys
from pathlib import Path
payload = json.load(sys.stdin)
spec = payload["manifest"]
action = sys.argv[1]
if action == "prepare":
    print(json.dumps(dict(isolated=True, watchdog_armed=True)))
elif action == "restore":
    print(json.dumps(dict(healthy=True)))
else:
    root = Path(sys.argv[2]) / "dataset"
    fixture = json.loads((root / "manifest.json").read_text())["baseline"]
    hashes = {k:v["sha256"] for k,v in fixture["files"].items()}
    paths = sorted(fixture["dirs"] + list(hashes))
    report = dict(execution="one", errors=[], error_count=0)
    print(json.dumps(dict(id=spec["id"], case=spec["scenario"], client="smb-rs",
        dataset_sha256=payload["dataset_sha256"], observed_paths=paths, exit_code=0,
        execution="one", callback=report, ch_report=report, expected_errors=[],
        expected_rows=paths, ch_rows=paths, committed=True, premature_commit=False,
        source_hashes=hashes, target_hashes=hashes, partial_files=[], checkpoint_before=67108864, checkpoint_file="SMB 专项/large file.bin",
        resume_started=True)))
''')
            driver.chmod(0o700)
            with patch.object(nightly.engine, "EVIDENCE_ROOT", Path(work)/"evidence"), \
                 patch.dict("os.environ", {"LISA_FI_DRIVER":str(driver)}), patch("builtins.print"):
                self.assertEqual(nightly.run_selected([case], {}), 0)
            verdict = next(Path(work).rglob("verdict.json"))
            self.assertEqual(json.loads(verdict.read_text())["case_id"], case.id)
            self.assertTrue((verdict.parent/"dataset.json").exists())

    def test_missing_driver_blocks(self):
        case, = nightly.engine.select(nightly.engine.load_cases(), "FT_STD-FSCAN_CIFS-0001")
        with tempfile.TemporaryDirectory() as work, patch.dict("os.environ", {"LISA_FI_DRIVER":""}), \
             patch.object(nightly.engine, "EVIDENCE_ROOT", Path(work)), patch("builtins.print"):
            self.assertEqual(nightly.run_selected([case], {}), 2)
            self.assertEqual(json.loads(next(Path(work).rglob("verdict.json")).read_text())["status"], "blocked")

    def test_nightly_smb_only_never_dispatches_old_cases(self):
        with patch.object(sys, "argv", ["nightly.py", "--suite", "smb-lisa"]), \
             patch.object(nightly, "run_selected", return_value=0) as dispatch:
            self.assertEqual(nightly.main(), 0)
        selected, _ = dispatch.call_args.args
        expected = json.loads((ROOT / "manifest/smb-lisa.json").read_text())["cases"]
        self.assertEqual([c.id for c in selected], [c["id"] for c in expected])
        self.assertTrue(nightly.LOCAL.isdisjoint(c.id for c in selected))
