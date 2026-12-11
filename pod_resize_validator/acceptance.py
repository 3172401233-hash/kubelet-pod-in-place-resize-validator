from __future__ import annotations

import argparse
import json
import platform
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .campaign import run_campaign
from .config import ValidatorConfig
from .naive import run_naive_incident
from .scenario import run_incident_scenario, run_rollback_restart_drill


def _memory_reports_within_caps(*reports: dict[str, Any]) -> bool:
    for report in reports:
        for value in report.values():
            if isinstance(value, dict):
                if value.get("within_caps") is False:
                    return False
                if not _memory_reports_within_caps(value):
                    return False
    return True


def run_acceptance(*, quick: bool = False) -> dict[str, Any]:
    config = ValidatorConfig()
    campaign = run_campaign(
        config,
        count=120 if quick else None,
        terminal_faults=1 if quick else None,
    )
    incident = run_incident_scenario(config)
    drill = run_rollback_restart_drill(config)
    naive = run_naive_incident()

    expected_naive_codes = {
        "DUPLICATE_CAPACITY_RECORD",
        "WRONG_ADMISSION_VIEW_DIVERGENCE",
        "NODE_MEMORY_PRESSURE",
    }
    naive_codes = set(naive.get("violation_codes", []))
    memory_ok = _memory_reports_within_caps(
        campaign.get("memory", {}),
        incident.get("memory", {}),
        drill.get("memory", {}),
    )

    checks = {
        "all_containers_success_ratio_at_least_99_percent": (
            campaign["slo"]["success_ratio_pass"]
        ),
        "all_successful_resizes_complete_within_2_seconds": (
            campaign["slo"]["deadline_pass"]
            and campaign["counts"]["deadline_violations"] == 0
        ),
        "zero_invariant_violations_in_campaign": (
            campaign["counts"]["invariant_violations"] == 0
        ),
        "zero_node_duplicate_oversell": (
            campaign["counts"]["duplicate_oversell_events"] == 0
        ),
        "unaffected_pods_continue": (
            campaign["counts"]["background_issues"] == 0
            and campaign["counts"]["background_container_checks"] > 0
        ),
        "pod_pending_checkpoint_capacity_memory_caps": memory_ok,
        "incident_interleaving_safe_replay": incident["passed"],
        "failure_rollback_and_checkpoint_restart": drill["passed"],
        "naive_negative_control_reproduces_incident": (
            naive["reproduced"] and expected_naive_codes.issubset(naive_codes)
        ),
    }
    report = {
        "schema": "kubelet-pod-in-place-resize-acceptance/1",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "mode": "quick" if quick else "full",
        "environment": {
            "python": sys.version.split()[0],
            "platform": platform.platform(),
            "implementation": "Python standard-library-only deterministic validator",
        },
        "contract": {
            "deadline_seconds": config.deadline_seconds,
            "success_ratio_floor": config.success_ratio_floor,
            "all_containers_must_converge_to_one_generation": True,
            "failed_generation_rolls_back_to_last_runnable": True,
            "checkpoint_or_restart_cannot_reactivate_failed_generation": True,
            "capacity_ledger_prevents_duplicate_oversell": True,
            "fixed_memory_caps_for_named_records": True,
            "unaffected_pods_keep_running": True,
        },
        "checks": checks,
        "passed": all(checks.values()),
        "campaign": campaign,
        "incident": incident,
        "rollback_restart_drill": drill,
        "naive_negative_control": naive,
    }
    return report


def write_report(report: dict[str, Any], output: str | Path | None) -> Path | None:
    if output is None:
        return None
    path = Path(output)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(report, ensure_ascii=False, indent=2, sort_keys=False) + "\n",
        encoding="utf-8",
    )
    return path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="pod-resize-validator",
        description="Validate atomic kubelet Pod in-place resize generations and SLOs.",
    )
    parser.add_argument(
        "--output",
        default="artifacts/pod-resize-acceptance.json",
        help="JSON report output path.",
    )
    parser.add_argument("--quick", action="store_true", help="Use a smaller campaign.")
    parser.add_argument(
        "--strict",
        action="store_true",
        help="Exit non-zero if any acceptance contract fails.",
    )
    args = parser.parse_args(argv)

    report = run_acceptance(quick=args.quick)
    output_path = write_report(report, args.output)
    campaign = report["campaign"]
    summary = {
        "passed": report["passed"],
        "output": str(output_path) if output_path else None,
        "mode": report["mode"],
        "campaign": campaign["counts"],
        "slo": campaign["slo"],
        "incident_passed": report["incident"]["passed"],
        "rollback_restart_passed": report["rollback_restart_drill"]["passed"],
        "naive_reproduced": report["naive_negative_control"]["reproduced"],
        "checks": report["checks"],
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    if args.strict and not report["passed"]:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
