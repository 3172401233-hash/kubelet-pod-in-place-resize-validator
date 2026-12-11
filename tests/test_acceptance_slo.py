import json
import tempfile
import unittest
from pathlib import Path

from pod_resize_validator.acceptance import main, run_acceptance
from pod_resize_validator.campaign import run_campaign
from pod_resize_validator.config import ValidatorConfig
from pod_resize_validator.naive import run_naive_incident
from pod_resize_validator.scenario import (
    run_incident_scenario,
    run_rollback_restart_drill,
)


class CampaignSLOTest(unittest.TestCase):
    def test_quick_campaign_meets_ratio_latency_and_bounds(self) -> None:
        report = run_campaign(ValidatorConfig(), count=120, terminal_faults=1)
        self.assertTrue(report["passed"], report.get("violation_samples"))
        self.assertGreaterEqual(
            report["slo"]["all_containers_success_ratio"], 0.99
        )
        self.assertLessEqual(report["slo"]["successful_duration_max_s"], 2.0)
        self.assertEqual(report["counts"]["invariant_violations"], 0)
        self.assertEqual(report["counts"]["duplicate_oversell_events"], 0)
        self.assertEqual(report["counts"]["background_issues"], 0)
        self.assertTrue(report["memory_caps_respected"])

    def test_incident_and_rollback_restart_scenarios_pass(self) -> None:
        incident = run_incident_scenario()
        self.assertTrue(incident["passed"], json.dumps(incident["checks"], ensure_ascii=False))
        drill = run_rollback_restart_drill()
        self.assertTrue(drill["passed"], json.dumps(drill["checks"], ensure_ascii=False))

    def test_naive_negative_control_reproduces_all_failure_modes(self) -> None:
        naive = run_naive_incident()
        self.assertTrue(naive["reproduced"])
        codes = set(naive["violation_codes"])
        self.assertIn("DUPLICATE_CAPACITY_RECORD", codes)
        self.assertIn("WRONG_ADMISSION_VIEW_DIVERGENCE", codes)
        self.assertIn("NODE_MEMORY_PRESSURE", codes)

    def test_acceptance_cli_quick_strict_writes_passing_report(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "report.json"
            exit_code = main(["--quick", "--output", str(output), "--strict"])
            self.assertEqual(exit_code, 0)
            report = json.loads(output.read_text(encoding="utf-8"))
            self.assertTrue(report["passed"])
            self.assertEqual(report["mode"], "quick")

    def test_run_acceptance_quick_contract(self) -> None:
        report = run_acceptance(quick=True)
        self.assertTrue(report["passed"], json.dumps(report["checks"], indent=2))
        self.assertGreaterEqual(
            report["campaign"]["slo"]["all_containers_success_ratio"], 0.99
        )


if __name__ == "__main__":
    unittest.main()
