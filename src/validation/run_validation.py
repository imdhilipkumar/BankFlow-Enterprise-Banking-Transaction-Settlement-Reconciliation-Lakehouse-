
"""Run all BankFlow data quality validators."""

import json
import subprocess
import sys

from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter


PROJECT_ROOT = Path(__file__).resolve().parents[2]

VALIDATION_DIR = PROJECT_ROOT / "src" / "validation"

REPORT_PATH = (
    PROJECT_ROOT
    / "data"
    / "generated"
    / "validation"
    / "data_quality_report.json"
)

VALIDATORS = [
    "validate_schemas.py",
    "validate_datasets.py",
    "validate_financials.py",
    "validate_exceptions.py",
]


def run_validator(script_name):

    start_time = perf_counter()

    script_path = VALIDATION_DIR / script_name

    result = subprocess.run(
        [sys.executable, str(script_path)],
        cwd=PROJECT_ROOT,
        check=False,
    )

    return {
        "validator": script_name,
        "status": (
            "PASSED"
            if result.returncode == 0
            else "FAILED"
        ),
        "exit_code": result.returncode,
        "duration_seconds": round(
            perf_counter() - start_time,
            3,
        ),
    }


def export_report(report):

    REPORT_PATH.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    with REPORT_PATH.open(
        "w",
        encoding="utf-8",
    ) as file:

        json.dump(report, file, indent=4)

    with REPORT_PATH.open(
        "r",
        encoding="utf-8",
    ) as file:

        exported_report = json.load(file)

    if exported_report != report:
        raise ValueError("Report round-trip validation failed.")


def main():

    start_time = perf_counter()

    started_at = datetime.now(timezone.utc).isoformat()

    results = []

    print("\nBankFlow - Master Data Quality Validation")
    print("=" * 65)

    for index, script_name in enumerate(
        VALIDATORS,
        start=1,
    ):

        print(
            f"\n[{index}/{len(VALIDATORS)}] "
            f"Running {script_name}",
            flush=True,
        )

        result = run_validator(script_name)

        results.append(result)

    passed = sum(
        result["status"] == "PASSED"
        for result in results
    )

    failed = len(results) - passed

    report = {
        "project_name": "BankFlow",
        "started_at": started_at,
        "completed_at": datetime.now(
            timezone.utc
        ).isoformat(),
        "total_validators": len(results),
        "passed_validators": passed,
        "failed_validators": failed,
        "overall_status": (
            "PASSED" if failed == 0 else "FAILED"
        ),
        "duration_seconds": round(
            perf_counter() - start_time,
            3,
        ),
        "validation_results": results,
    }

    export_report(report)

    print("\nBankFlow - Data Quality Summary")
    print("=" * 65)

    for result in results:

        print(
            f"{result['validator']:<30}"
            f"{result['status']:>10}"
            f" | {result['duration_seconds']:.2f}s"
        )

    print("-" * 65)

    print(f"Total validators : {len(results)}")
    print(f"Passed validators: {passed}")
    print(f"Failed validators: {failed}")
    print(f"Total duration   : {report['duration_seconds']}s")
    print(f"Overall status   : {report['overall_status']}")

    print(f"\nReport saved: {REPORT_PATH}")
    print("Report export validation: PASSED")

    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
