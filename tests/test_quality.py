"""Every data quality check must hold, including the pinned known defects."""

from __future__ import annotations

import pytest

from src.config import QUALITY_REPORT
from src.quality_checks import CHECKS, profile, run_checks, write_report


@pytest.mark.parametrize("check", CHECKS, ids=[c.name for c in CHECKS])
def test_check_passes(con, check):
    value = con.execute(check.sql).fetchone()[0]
    assert check.ok(value), (
        f"{check.name}: expected {check.expected}, observed {value}"
    )


def test_no_error_severity_failures(con):
    results = run_checks(con)
    failures = [
        r for r in results if r["severity"] == "error" and not r["passed"]
    ]
    assert failures == [], f"error checks failed: {[f['name'] for f in failures]}"


def test_report_is_written(con):
    write_report(run_checks(con), profile(con))
    assert QUALITY_REPORT.exists()
    text = QUALITY_REPORT.read_text(encoding="utf-8")
    assert "Data Quality Report" in text
    assert "FAIL" not in text


def test_profile_covers_every_column(con):
    columns = [row[0] for row in con.execute("DESCRIBE season_stats").fetchall()]
    profiled = {row["column"] for row in profile(con)}
    assert set(columns) == profiled
