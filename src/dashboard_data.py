"""Data access layer for the Streamlit dashboard.

Deliberately free of any Streamlit import: every function here takes an open
DuckDB connection and returns a pandas frame, so the dashboard's numbers can be
unit-tested without a browser or a running server. `dashboard/app.py` is only
layout and widgets on top of this module.

All queries read the same views the CLI pipeline builds (`make db`), so the
dashboard can never disagree with `reports/` or README.md.
"""

from __future__ import annotations

import duckdb
import pandas as pd

from src.classify_clusters import FEATURES, fit, load_cohort
from src.config import DB_PATH, MP_QUALIFYING
from src.quality_checks import run_checks

# Rate columns a user may rank a season by, with display labels.
RATE_CHOICES = {
    "pts_per_36": "Points / 36 min",
    "ast_per_36": "Assists / 36 min",
    "trb_per_36": "Rebounds / 36 min",
    "stl_per_36": "Steals / 36 min",
    "blk_per_36": "Blocks / 36 min",
    "true_shooting": "True shooting",
    "pts_36_z": "Points / 36, era-adjusted (z)",
}


def connect(db_path=DB_PATH, read_only: bool = True) -> duckdb.DuckDBPyConnection:
    """Open the pipeline database. Fails loudly if `make db` has not run."""
    if not db_path.exists():
        raise FileNotFoundError(
            f"database not found at {db_path}; run `make db` first"
        )
    return duckdb.connect(str(db_path), read_only=read_only)


def era_seasons(con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    """Per-season league context: raw volume, per-36 rate, scoring index.

    `pts_per_player` is the single canonical definition of raw volume in this
    project, and every consumer (figures, dashboard, README, findings memo)
    reads it from here:

        SUM(PTS) / COUNT(DISTINCT Player)  over season_stats_team

    `season_stats_team` excludes `Tm = 'TOT'` rows, so a player traded
    mid-season is counted once instead of twice, and `COUNT(DISTINCT Player)`
    makes that explicit rather than relying on the view alone. No minutes
    filter is applied: the point of the series is raw volume, including the
    bench. Decade aggregates must be the mean of these yearly values, never a
    ratio of decade sums (which divides ten years of points by ten years of
    distinct players and inflates the result roughly tenfold).
    """
    return con.execute(
        f"""
        SELECT e.Year,
               e.lg_pts_per_36,
               e.scoring_index,
               e.lg_ast_per_36,
               e.lg_trb_per_36,
               m.avg_mp,
               v.pts_per_player
        FROM season_era_index e
        JOIN (
            SELECT Year, AVG(MP) AS avg_mp
            FROM player_rates
            WHERE MP >= {MP_QUALIFYING}
            GROUP BY Year
        ) m USING (Year)
        JOIN (
            SELECT Year, SUM(PTS) / COUNT(DISTINCT Player) AS pts_per_player
            FROM season_stats_team
            WHERE PTS IS NOT NULL
            GROUP BY Year
        ) v USING (Year)
        ORDER BY e.Year
        """
    ).df()


def era_decades(con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    """Mean scoring index per decade, for the bar view."""
    return con.execute(
        """
        SELECT (Year // 10) * 10 AS decade,
               AVG(scoring_index) AS scoring_index,
               COUNT(*) AS seasons
        FROM season_era_index
        GROUP BY decade
        ORDER BY decade
        """
    ).df()


def volume_by_decade(con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    """Decade means of the canonical volume series (mean of yearly ratios)."""
    return con.execute(
        """
        WITH yearly AS (
            SELECT Year, SUM(PTS) / COUNT(DISTINCT Player) AS pts_per_player
            FROM season_stats_team
            WHERE PTS IS NOT NULL
            GROUP BY Year
        )
        SELECT (Year // 10) * 10 AS decade,
               AVG(pts_per_player) AS pts_per_player,
               COUNT(*) AS seasons
        FROM yearly
        GROUP BY decade
        ORDER BY decade
        """
    ).df()


def season_leaders(con: duckdb.DuckDBPyConnection, year: int,
                   rate: str = "pts_per_36", limit: int = 15) -> pd.DataFrame:
    """Top players of one season by a chosen rate, with the era z alongside."""
    if rate not in RATE_CHOICES:
        raise ValueError(f"unknown rate {rate!r}; choose from {sorted(RATE_CHOICES)}")
    return con.execute(
        f"""
        SELECT Player, Tm, Age, Pos, G, MP,
               ROUND(pts_per_36, 2)  AS pts_per_36,
               ROUND(ast_per_36, 2)  AS ast_per_36,
               ROUND(trb_per_36, 2)  AS trb_per_36,
               ROUND(stl_per_36, 2)  AS stl_per_36,
               ROUND(blk_per_36, 2)  AS blk_per_36,
               ROUND(true_shooting, 3) AS true_shooting,
               pts_36_z, ast_36_z, trb_36_z
        FROM player_era_adjusted
        WHERE Year = ? AND MP >= {MP_QUALIFYING} AND {rate} IS NOT NULL
        ORDER BY {rate} DESC
        LIMIT ?
        """,
        [year, limit],
    ).df()


def search_players(con: duckdb.DuckDBPyConnection, query: str,
                   limit: int = 30) -> pd.DataFrame:
    """Substring search over the clustered cohort, best careers first."""
    pattern = f"%{(query or '').strip()}%"
    return con.execute(
        """
        SELECT Player, seasons, career_mp, career_pts,
               ROUND(pts_per_100_poss, 1) AS pts_per_100_poss,
               ROUND(ast_per_100_poss, 1) AS ast_per_100_poss,
               ROUND(trb_per_100_poss, 1) AS trb_per_100_poss,
               ROUND(career_ts, 3) AS career_ts
        FROM career_rates
        WHERE Player ILIKE ?
        ORDER BY career_mp DESC
        LIMIT ?
        """,
        [pattern, limit],
    ).df()


def player_seasons(con: duckdb.DuckDBPyConnection, player: str) -> pd.DataFrame:
    """One player's season-by-season rates, raw and era-adjusted."""
    return con.execute(
        """
        SELECT Year, Tm, Age, Pos, G, MP,
               ROUND(pts_per_36, 2) AS pts_per_36,
               ROUND(ast_per_36, 2) AS ast_per_36,
               ROUND(trb_per_36, 2) AS trb_per_36,
               ROUND(true_shooting, 3) AS true_shooting,
               pts_36_z, ast_36_z, trb_36_z,
               ROUND(player_poss, 0) AS player_poss
        FROM player_era_adjusted
        WHERE Player = ?
        ORDER BY Year
        """,
        [player],
    ).df()


def cluster_cohort(con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    """The clustered career cohort: features plus canonical cluster labels."""
    return fit(load_cohort(con))[0]


def cluster_summary(cohort: pd.DataFrame) -> pd.DataFrame:
    """Per-cluster profile table, ordered by cluster size."""
    spec = {"n": ("Player", "size")}
    for feature in FEATURES:
        spec[feature] = (feature, "mean")
    spec["career_mp"] = ("career_mp", "mean")
    spec["seasons"] = ("seasons", "mean")
    out = (cohort.groupby(["cluster", "cluster_name"])
           .agg(**spec)
           .reset_index()
           .sort_values("n", ascending=False))
    for col in FEATURES + ["career_mp", "seasons"]:
        out[col] = out[col].round(2)
    return out


def cluster_members(cohort: pd.DataFrame, cluster_name: str) -> pd.DataFrame:
    """Members of one archetype, longest careers first."""
    sub = cohort[cohort["cluster_name"] == cluster_name].copy()
    cols = ["Player", "seasons", "career_mp", "career_pts"] + FEATURES
    return sub[cols].sort_values("career_mp", ascending=False).round(2)


def quality_results(con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    """The same 15 assertions `make quality` runs, as a frame."""
    return pd.DataFrame(run_checks(con))


def aging_frames(con: duckdb.DuckDBPyConnection) -> dict[str, pd.DataFrame]:
    """Aging curves by archetype, from the same code `make aging` runs.

    Returns the delta-method level curve, the cross-sectional contrast, the
    per-age deltas and the peak table, so the dashboard tab and
    reports/aging_curves.md can never disagree.
    """
    from src.aging_curves import (
        cross_sectional,
        cumulative_curve,
        delta_curve,
        delta_pairs,
        load_age_seasons,
        peak_and_decline,
    )

    seasons = load_age_seasons(con)
    cross = cross_sectional(seasons)
    pairs = delta_pairs(seasons)
    delta = delta_curve(pairs)
    curve = cumulative_curve(delta)
    return {
        "curve": curve,
        "cross": cross,
        "delta": delta,
        "peaks": peak_and_decline(curve),
        "pairs": pairs,
    }


def era_extremes(con: duckdb.DuckDBPyConnection) -> dict[str, dict]:
    """Easiest and hardest scoring seasons, for headline metrics."""
    frame = era_seasons(con)
    lo = frame.loc[frame["scoring_index"].idxmin()]
    hi = frame.loc[frame["scoring_index"].idxmax()]
    return {
        "easiest": {"year": int(hi["Year"]), "index": round(float(hi["scoring_index"]), 3)},
        "hardest": {"year": int(lo["Year"]), "index": round(float(lo["scoring_index"]), 3)},
        "seasons": int(len(frame)),
    }
