"""Build the DuckDB database from the raw CSVs.

The build is idempotent: it drops and recreates every table, so `make db` always
produces the same database from the same inputs.

Cleaning applied here (and nowhere else, so it stays auditable):
  * 67 fully blank rows (no Player, no Year) are dropped.
  * The two empty helper columns `blanl` and `blank2` are dropped.
  * The unnamed CSV index column becomes `source_row_id`, a stable row key.
  * `Year` is cast from DOUBLE to INTEGER.
  * `Players.collage` is renamed to `college` (typo in the source file).

No rows are deduplicated and no TOT rows are removed: `Tm = 'TOT'` rows are
season totals for players who changed teams mid-season, and keeping them in a
separate view is what makes double counting visible instead of silent.
"""

from __future__ import annotations

import sys

import duckdb

from src.config import (
    DB_PATH,
    PLAYERS_CSV,
    PLAYER_DATA_CSV,
    SEASON_STATS_CSV,
    ensure_dirs,
)

SEASON_STATS_DDL = """
CREATE OR REPLACE TABLE season_stats AS
SELECT
    CAST(column00 AS INTEGER) AS source_row_id,
    CAST(Year AS INTEGER)     AS Year,
    * EXCLUDE (column00, Year, blanl, blank2)
FROM read_csv_auto(?, header = true)
WHERE Player IS NOT NULL
"""

PLAYERS_DDL = """
CREATE OR REPLACE TABLE players AS
SELECT
    Player,
    CAST(height AS INTEGER) AS height,
    CAST(weight AS INTEGER) AS weight,
    collage                 AS college,
    CAST(born AS INTEGER)   AS born,
    birth_city,
    birth_state
FROM read_csv_auto(?, header = true)
WHERE Player IS NOT NULL
"""

PLAYER_DATA_DDL = """
CREATE OR REPLACE TABLE player_data AS
SELECT
    name                    AS Player,
    CAST(year_start AS INTEGER) AS year_start,
    CAST(year_end AS INTEGER)   AS year_end,
    position,
    height,
    CAST(weight AS INTEGER) AS weight,
    birth_date,
    college
FROM read_csv_auto(?, header = true)
WHERE name IS NOT NULL
"""

VIEWS_DDL = """
CREATE OR REPLACE VIEW season_stats_team AS
SELECT * FROM season_stats WHERE Tm <> 'TOT';

CREATE OR REPLACE VIEW season_stats_tot AS
SELECT * FROM season_stats WHERE Tm = 'TOT';

CREATE OR REPLACE VIEW player_season AS
SELECT
    Player,
    Year,
    Tm,
    SUM(PTS) AS PTS,
    SUM(AST) AS AST,
    SUM(TRB) AS TRB,
    SUM(MP)  AS MP,
    SUM(G)   AS G
FROM season_stats_team
GROUP BY Player, Year, Tm;
"""


def build(db_path=DB_PATH) -> duckdb.DuckDBPyConnection:
    """Create the database and return an open connection to it."""
    ensure_dirs()
    if db_path.exists():
        db_path.unlink()
    for suffix in (".wal",):
        stale = db_path.with_suffix(db_path.suffix + suffix)
        if stale.exists():
            stale.unlink()

    con = duckdb.connect(str(db_path))
    con.execute(SEASON_STATS_DDL, [str(SEASON_STATS_CSV)])
    con.execute(PLAYERS_DDL, [str(PLAYERS_CSV)])
    con.execute(PLAYER_DATA_DDL, [str(PLAYER_DATA_CSV)])
    con.execute(VIEWS_DDL)
    return con


def main() -> int:
    con = build()
    rows = con.execute("SELECT COUNT(*) FROM season_stats").fetchone()[0]
    players = con.execute("SELECT COUNT(*) FROM players").fetchone()[0]
    years = con.execute("SELECT MIN(Year), MAX(Year) FROM season_stats").fetchone()
    print(f"built {DB_PATH}")
    print(f"  season_stats : {rows:,} rows")
    print(f"  players      : {players:,} rows")
    print(f"  seasons      : {years[0]}-{years[1]}")
    con.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
