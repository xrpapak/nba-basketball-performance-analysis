"""Execute every query in sql/ against the built database.

Each statement is written to reports/queries/<file>_q<NN>.csv so results are
inspectable without opening a SQL client. A statement that fails aborts the run
with a non-zero exit code, which is what `make queries` relies on.
"""

from __future__ import annotations

import re
import sys

import duckdb

from src.config import DB_PATH, QUERY_OUTPUT_DIR, SQL_DIR, ensure_dirs

STATEMENT_SEPARATOR = ";"


def strip_comments(sql: str) -> str:
    """Remove `--` line comments, leaving string literals untouched."""
    out = []
    for line in sql.splitlines():
        in_string = False
        cut = len(line)
        i = 0
        while i < len(line):
            char = line[i]
            if char == "'":
                in_string = not in_string
            elif not in_string and line.startswith("--", i):
                cut = i
                break
            i += 1
        out.append(line[:cut])
    return "\n".join(out)


def split_statements(sql: str) -> list[str]:
    cleaned = strip_comments(sql)
    return [part.strip() for part in cleaned.split(STATEMENT_SEPARATOR) if part.strip()]


def run_file(con: duckdb.DuckDBPyConnection, path) -> list[dict]:
    statements = split_statements(path.read_text(encoding="utf-8"))
    results = []
    for index, statement in enumerate(statements, start=1):
        frame = con.execute(statement).df()
        out_path = QUERY_OUTPUT_DIR / f"{path.stem}_q{index:02d}.csv"
        frame.to_csv(out_path, index=False)
        results.append(
            {
                "file": path.name,
                "query": index,
                "rows": len(frame),
                "columns": len(frame.columns),
                "output": out_path.name,
            }
        )
    return results


def main() -> int:
    if not DB_PATH.exists():
        print(f"database not found at {DB_PATH}; run `make db` first", file=sys.stderr)
        return 2
    ensure_dirs()
    for stale in QUERY_OUTPUT_DIR.glob("*.csv"):
        stale.unlink()

    con = duckdb.connect(str(DB_PATH), read_only=True)
    files = sorted(SQL_DIR.glob("*.sql"))
    if not files:
        print(f"no .sql files found in {SQL_DIR}", file=sys.stderr)
        return 2

    total = 0
    failures = 0
    for path in files:
        try:
            results = run_file(con, path)
        except Exception as exc:  # noqa: BLE001 - report and continue to next file
            failures += 1
            print(f"FAIL {path.name}: {exc}", file=sys.stderr)
            continue
        total += len(results)
        for r in results:
            print(f"ok   {r['file']:34} q{r['query']:02d}  {r['rows']:>6} rows -> {r['output']}")
    con.close()

    print(f"\n{total} statements executed, {failures} file(s) failed")
    print(f"output in {QUERY_OUTPUT_DIR}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
