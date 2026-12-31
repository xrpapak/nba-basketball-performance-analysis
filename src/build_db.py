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

-- Era adjustment layer (Phase 2).
--
-- Per-36 rates cover the full 1950-2017 span. Player possessions used
-- (FGA + 0.44*FTA + TOV) need TOV, so they exist only from 1978 onward.
-- The Oliver team formula (minus ORB) is deliberately NOT used per player:
-- an offensive rebound extends a possession finished by a teammate, so it
-- belongs in the team denominator, not in an individual's usage.

CREATE OR REPLACE VIEW player_rates AS
SELECT
    Player,
    Year,
    Tm,
    Age,
    Pos,
    G,
    MP,
    PTS,
    AST,
    TRB,
    STL,
    BLK,
    TOV,
    ORB,
    FGA,
    FTA,
    FG,
    36.0 * PTS / MP AS pts_per_36,
    36.0 * AST / MP AS ast_per_36,
    36.0 * TRB / MP AS trb_per_36,
    36.0 * STL / MP AS stl_per_36,
    36.0 * BLK / MP AS blk_per_36,
    36.0 * TOV / MP AS tov_per_36,
    PTS / (2.0 * (FGA + 0.44 * FTA)) AS true_shooting,
    CASE WHEN Year >= 1978 THEN
        FGA + 0.44 * FTA + TOV
    END AS player_poss
FROM season_stats_team
WHERE MP IS NOT NULL AND MP > 0 AND PTS IS NOT NULL;

-- League baselines, only counting seasons that are meaningful per minute.
CREATE OR REPLACE VIEW league_rates AS
SELECT
    Year,
    AVG(pts_per_36) AS lg_pts_per_36,
    STDDEV(pts_per_36) AS lg_pts_per_36_sd,
    AVG(ast_per_36) AS lg_ast_per_36,
    STDDEV(ast_per_36) AS lg_ast_per_36_sd,
    AVG(trb_per_36) AS lg_trb_per_36,
    STDDEV(trb_per_36) AS lg_trb_per_36_sd
FROM player_rates
WHERE MP >= 200
GROUP BY Year;

CREATE OR REPLACE VIEW season_era_index AS
SELECT
    Year,
    lg_pts_per_36,
    lg_pts_per_36 / AVG(lg_pts_per_36) OVER () AS scoring_index,
    lg_ast_per_36,
    lg_trb_per_36
FROM league_rates;

-- Per-36 rates with the season mean removed and scaled by its SD: players from
-- different eras become comparable on the same numerical footing.
CREATE OR REPLACE VIEW player_era_adjusted AS
SELECT
    r.*,
    ROUND((r.pts_per_36 - l.lg_pts_per_36) / l.lg_pts_per_36_sd, 3) AS pts_36_z,
    ROUND((r.ast_per_36 - l.lg_ast_per_36) / l.lg_ast_per_36_sd, 3) AS ast_36_z,
    ROUND((r.trb_per_36 - l.lg_trb_per_36) / l.lg_trb_per_36_sd, 3) AS trb_36_z
FROM player_rates r
JOIN league_rates l USING (Year);

-- Career aggregation on the possession-complete window (1978-2017). Rates are
-- computed from career sums, so heavy seasons weight the career rate properly.
-- The eligibility filters (3+ seasons, 3000+ career MP) keep low-minute bench
-- noise out of the cluster space.
CREATE OR REPLACE VIEW career_rates AS
SELECT
    Player,
    MIN(Year) AS first_year,
    MAX(Year) AS last_year,
    COUNT(*) AS seasons,
    SUM(MP) AS career_mp,
    SUM(PTS) AS career_pts,
    SUM(player_poss) AS career_poss,
    100.0 * SUM(PTS) / SUM(player_poss) AS pts_per_100_poss,
    100.0 * SUM(AST) / SUM(player_poss) AS ast_per_100_poss,
    100.0 * SUM(TRB) / SUM(player_poss) AS trb_per_100_poss,
    100.0 * SUM(STL + BLK) / SUM(player_poss) AS defense_per_100_poss,
    100.0 * SUM(TOV) / SUM(player_poss) AS tov_per_100_poss,
    SUM(PTS) / (2.0 * (SUM(FGA) + 0.44 * SUM(FTA))) AS career_ts,
    -- Minutes-weighted, not a mean of per-season rates: a 200-minute stint must
    -- not weigh the same as a 3,000-minute season. AVG(pts_per_36) understated
    -- traded players by ~1 point per 36 (Chris Webber 18.88 vs 20.05).
    36.0 * SUM(PTS) / SUM(MP) AS career_pts_per_36,
    SUM(pts_36_z * MP) / SUM(MP) AS career_pts_36_z,
    SUM(ast_36_z * MP) / SUM(MP) AS career_ast_36_z,
    SUM(trb_36_z * MP) / SUM(MP) AS career_trb_36_z
FROM player_era_adjusted
WHERE Year >= 1978
GROUP BY Player
HAVING COUNT(*) >= 3
   AND SUM(MP) >= 3000
   AND COUNT(*) = COUNT(player_poss);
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
