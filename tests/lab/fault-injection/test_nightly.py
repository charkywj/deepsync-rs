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
        with patch("nightly.subprocess.run") as run:
            run.side_effect = [n.subprocess.CompletedProcess([], 0, '{"isolated":true,"watchdog_armed":true}'),
                               n.subprocess.TimeoutExpired([], 1),
                               n.subprocess.CompletedProcess([], 0, '{"healthy":false}')]
            with self.assertRaises(RuntimeError):
                n.isolated("driver", next(n.matrix()))
            self.assertEqual("restore", run.call_args.args[0][1])
