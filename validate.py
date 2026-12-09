#!/usr/bin/env python3
"""Command-line entry point for the QUIC migration guard acceptance suite."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from quic_migration_guard.acceptance import run_acceptance


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    root = Path(__file__).resolve().parent
    parser = argparse.ArgumentParser(
        description="Validate authoritative QUIC migration generation, stream continuity, recovery, and SLA gates."
    )
    parser.add_argument("--quick", action="store_true", help="use a smaller deterministic acceptance workload")
    parser.add_argument("--seed", type=int, default=76301, help="deterministic simulation seed")
    parser.add_argument(
        "--report-path",
        default=str(root / "artifacts" / "quic-migration-guard-report.json"),
        help="JSON report output path",
    )
    parser.add_argument("--no-write-report", action="store_true", help="print summary without writing JSON")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    report = run_acceptance(quick=args.quick, seed=args.seed)

    for check in report["checks"]:
        status = "PASS" if check["ok"] else "FAIL"
        detail = check.get("detail")
        detail_text = ""
        if detail:
            detail_text = " -- " + json.dumps(detail, ensure_ascii=False, sort_keys=True)[:1200]
        print(f"[{status}] {check['name']}{detail_text}")

    summary = {
        "passed": report["passed"],
        "quick": report["quick"],
        "seed": report["seed"],
        "duration_s": round(report["duration_s"], 3),
        "gates": report["gates"],
        "recovery": {
            "episodes": report["recovery_suite"]["episodes"],
            "recovered": report["recovery_suite"]["recovered"],
            "success_rate": report["recovery_suite"]["success_rate"],
            "recovery_max_s": report["recovery_suite"]["recovery_max_s"],
        },
        "performance": {
            "median_throughput_ratio": report["performance_benchmark"]["median_throughput_ratio"],
            "median_p99_ratio": report["performance_benchmark"]["median_p99_ratio"],
            "worst_throughput_ratio": report["performance_benchmark"]["worst_throughput_ratio"],
            "worst_p99_ratio": report["performance_benchmark"]["worst_p99_ratio"],
        },
        "concurrency": {
            "workers": report["concurrency_stress"]["workers"],
            "unique_application_frames": report["concurrency_stress"]["unique_application_frames"],
            "commit_count": report["concurrency_stress"]["commit_count"],
            "duplicate_datagrams_absorbed": report["concurrency_stress"]["duplicate_datagrams_absorbed"],
        },
        "report_path": None if args.no_write_report else str(Path(args.report_path).resolve()),
    }
    print("\n" + json.dumps(summary, ensure_ascii=False, indent=2))

    if not args.no_write_report:
        path = Path(args.report_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        result_path = path.parent / "result.json"
        result_path.write_text(
            json.dumps({"uid": "76301", "B": summary, "report": str(path)}, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )

    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
