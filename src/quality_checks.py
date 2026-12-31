"""Data quality checks over the built database.

Every check is a single scalar SQL query plus a predicate on the result. Checks
come in two severities:

  error   - the pipeline is wrong if this fails; `make quality` exits non-zero.
  warning - a known, documented defect in the source data. The expected count is
            pinned, so the check fails if the defect grows or silently vanishes.

Run with `make quality` or `python -m src.quality_checks`.
"""

from __future__ import annotations

import sys
from dataclasses import dataclass
from typing import Any, Callable

import duckdb

from src.config import (
    DB_PATH,
    FIRST_SEASON,
    KNOWN_NAME_COLLISIONS,
    KNOWN_TOT_INCONSISTENCIES,
    KNOWN_TOT_WITHOUT_TEAM_ROWS,
    LAST_SEASON,
    ORB_FIRST_SEASON,
    QUALITY_REPORT,
    TOV_FIRST_SEASON,
    ensure_dirs,
)


@dataclass(frozen=True)
class Check:
    name: str
    description: str
    sql: str
    severity: str
    expected: str
    ok: Callable[[Any], bool]


CHECKS: list[Check] = [
    Check(
        "row_count",
        "season_stats is not empty",
        "SELECT COUNT(*) FROM season_stats",
        "error",
        "> 20000",
        lambda v: v > 20000,
    ),
    Check(
        "no_blank_rows",
        "no row is missing both Player and Year",
        "SELECT COUNT(*) FROM season_stats WHERE Player IS NULL OR Year IS NULL",
        "error",
        "= 0",
        lambda v: v == 0,
    ),
    Check(
        "source_row_id_unique",
        "source_row_id is a unique row key",
        "SELECT COUNT(*) - COUNT(DISTINCT source_row_id) FROM season_stats",
        "error",
        "= 0",
        lambda v: v == 0,
    ),
    Check(
        "season_range",
        "seasons span the documented range",
        "SELECT MIN(Year) * 10000 + MAX(Year) FROM season_stats",
        "error",
        f"= {FIRST_SEASON}{LAST_SEASON}",
        lambda v: v == FIRST_SEASON * 10000 + LAST_SEASON,
    ),
    Check(
        "no_negative_stats",
        "counting stats are never negative",
        """
        SELECT COUNT(*) FROM season_stats
        WHERE PTS < 0 OR AST < 0 OR TRB < 0 OR MP < 0 OR G < 0
        """,
        "error",
        "= 0",
        lambda v: v == 0,
    ),
    Check(
        "fg_le_fga",
        "made field goals never exceed attempts",
        "SELECT COUNT(*) FROM season_stats WHERE FG > FGA",
        "error",
        "= 0",
        lambda v: v == 0,
    ),
    Check(
        "ft_le_fta",
        "made free throws never exceed attempts",
        "SELECT COUNT(*) FROM season_stats WHERE FT > FTA",
        "error",
        "= 0",
        lambda v: v == 0,
    ),
    Check(
        "three_le_fg",
        "made threes never exceed made field goals",
        'SELECT COUNT(*) FROM season_stats WHERE "3P" > FG',
        "error",
        "= 0",
        lambda v: v == 0,
    ),
    Check(
        "trb_equals_orb_drb",
        "total rebounds equal offensive plus defensive",
        """
        SELECT COUNT(*) FROM season_stats
        WHERE TRB IS NOT NULL AND ORB IS NOT NULL AND DRB IS NOT NULL
          AND TRB <> ORB + DRB
        """,
        "error",
        "= 0",
        lambda v: v == 0,
    ),
    Check(
        "players_referential_integrity",
        "every season row has a matching players row",
        """
        SELECT COUNT(DISTINCT s.Player) FROM season_stats s
        ANTI JOIN players p USING (Player)
        """,
        "error",
        "= 0",
        lambda v: v == 0,
    ),
    Check(
        "name_collisions",
        "(Year, Player, Tm) is not unique: distinct players share a name",
        """
        SELECT COUNT(*) FROM (
            SELECT Year, Player, Tm FROM season_stats
            GROUP BY 1, 2, 3 HAVING COUNT(*) > 1
        )
        """,
        "warning",
        f"= {KNOWN_NAME_COLLISIONS} (Charles Jones, 1989 WSB)",
        lambda v: v == KNOWN_NAME_COLLISIONS,
    ),
    Check(
        "tot_consistency",
        "TOT rows equal the sum of that player's team rows",
        """
        WITH tot AS (
            SELECT Year, Player, PTS AS tot_pts FROM season_stats WHERE Tm = 'TOT'
        ),
        sums AS (
            SELECT Year, Player, SUM(PTS) AS sum_pts FROM season_stats
            WHERE Tm <> 'TOT' GROUP BY 1, 2
        )
        SELECT COUNT(*) FROM tot JOIN sums USING (Year, Player)
        WHERE ABS(tot.tot_pts - sums.sum_pts) > 0.5
        """,
        "warning",
        f"= {KNOWN_TOT_INCONSISTENCIES} (all caused by name collisions)",
        lambda v: v == KNOWN_TOT_INCONSISTENCIES,
    ),
    Check(
        "tot_without_team_rows",
        "TOT rows that have no per-team rows (early-era data gap)",
        """
        WITH tot AS (SELECT Year, Player FROM season_stats WHERE Tm = 'TOT'),
        sums AS (
            SELECT Year, Player FROM season_stats
            WHERE Tm <> 'TOT' GROUP BY 1, 2
        )
        SELECT COUNT(*) FROM tot ANTI JOIN sums USING (Year, Player)
        """,
        "warning",
        f"= {KNOWN_TOT_WITHOUT_TEAM_ROWS} (pre-1970s records)",
        lambda v: v == KNOWN_TOT_WITHOUT_TEAM_ROWS,
    ),
    Check(
        "orb_coverage",
        "offensive rebounds first recorded in the documented season",
        "SELECT MIN(Year) FROM season_stats WHERE ORB IS NOT NULL",
        "warning",
        f"= {ORB_FIRST_SEASON}",
        lambda v: v == ORB_FIRST_SEASON,
    ),
    Check(
        "tov_coverage",
        "turnovers first recorded in the documented season",
        "SELECT MIN(Year) FROM season_stats WHERE TOV IS NOT NULL",
        "warning",
        f"= {TOV_FIRST_SEASON}",
        lambda v: v == TOV_FIRST_SEASON,
    ),
]


def run_checks(con: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    results = []
    for check in CHECKS:
        value = con.execute(check.sql).fetchone()[0]
        results.append(
            {
                "name": check.name,
                "description": check.description,
                "severity": check.severity,
                "expected": check.expected,
                "observed": value,
                "passed": bool(check.ok(value)),
            }
        )
    return results


def profile(con: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    """Null share per column, so missingness is visible rather than assumed."""
    columns = [row[0] for row in con.execute("DESCRIBE season_stats").fetchall()]
    rows = con.execute("SELECT COUNT(*) FROM season_stats").fetchone()[0]
    out = []
    for column in columns:
        nulls = con.execute(
            f'SELECT COUNT(*) FROM season_stats WHERE "{column}" IS NULL'
        ).fetchone()[0]
        out.append(
            {
                "column": column,
                "null_pct": round(100.0 * nulls / rows, 1),
            }
        )
    return sorted(out, key=lambda r: r["null_pct"], reverse=True)


def write_report(results: list[dict[str, Any]], prof: list[dict[str, Any]]) -> None:
    ensure_dirs()
    errors = [r for r in results if r["severity"] == "error" and not r["passed"]]
    warnings = [r for r in results if r["severity"] == "warning" and not r["passed"]]

    lines = [
        "# Data Quality Report",
        "",
        "Generated by `make quality`. Do not edit by hand.",
        "",
        f"- Checks run: **{len(results)}**",
        f"- Errors: **{len(errors)}**",
        f"- Warnings: **{len(warnings)}**",
        "",
        "## Checks",
        "",
        "| Check | Severity | Expected | Observed | Status |",
        "|---|---|---|---|---|",
    ]
    for r in results:
        status = "PASS" if r["passed"] else "FAIL"
        lines.append(
            f"| `{r['name']}` | {r['severity']} | {r['expected']} "
            f"| {r['observed']} | {status} |"
        )

    lines += [
        "",
        "## Null share by column",
        "",
        "| Column | Null % |",
        "|---|---|",
    ]
    for row in prof:
        lines.append(f"| `{row['column']}` | {row['null_pct']} |")

    lines += [
        "",
        "## Known limitations",
        "",
        "- `ORB` is only recorded from "
        f"{ORB_FIRST_SEASON} and `TOV` from {TOV_FIRST_SEASON}, so possession-based",
        "  metrics cannot be computed before those seasons.",
        "- `(Year, Player, Tm)` is not a unique key: two different players named",
        "  Charles Jones played for WSB in 1989. Any grouping by `Player` alone",
        "  merges them.",
        "- TOT rows are season totals for players who changed teams. Queries that",
        "  aggregate raw stats must exclude `Tm = 'TOT'` or they double count.",
        "",
    ]

    QUALITY_REPORT.write_text("\n".join(lines), encoding="utf-8")


def main() -> int:
    if not DB_PATH.exists():
        print(f"database not found at {DB_PATH}; run `make db` first", file=sys.stderr)
        return 2
    con = duckdb.connect(str(DB_PATH), read_only=True)
    results = run_checks(con)
    prof = profile(con)
    con.close()
    write_report(results, prof)

    for r in results:
        mark = "ok  " if r["passed"] else "FAIL"
        print(f"[{mark}] {r['severity']:7} {r['name']:32} observed={r['observed']}")
    print(f"\nreport written to {QUALITY_REPORT}")

    failed_errors = [r for r in results if r["severity"] == "error" and not r["passed"]]
    if failed_errors:
        print(f"\n{len(failed_errors)} error check(s) failed", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
