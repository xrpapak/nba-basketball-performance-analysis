"""Era-adjustment views must reproduce the documented numbers and stay sane."""

from __future__ import annotations

import pytest

from src.config import POSSESSION_FIRST_SEASON


def test_player_rates_rows(con):
    rows = con.execute("SELECT COUNT(*) FROM player_rates").fetchone()[0]
    total = con.execute(
        "SELECT COUNT(*) FROM season_stats_team WHERE MP > 0 AND PTS IS NOT NULL"
    ).fetchone()[0]
    assert rows == total


def test_league_rates_cover_all_seasons_with_minutes(con):
    seasons = con.execute("SELECT COUNT(*) FROM league_rates").fetchone()[0]
    assert seasons == 66


def test_scoring_index_extremes(con):
    best = con.execute(
        "SELECT Year, scoring_index FROM season_era_index ORDER BY scoring_index DESC LIMIT 1"
    ).fetchone()
    assert best[0] == 1967
    assert 1.15 < best[1] < 1.17


def test_wilt_raw_vs_z_ranks(con):
    """The era artifact stated in the README, pinned: Wilt's 4,029 points is
    rank 1 raw but a much lower rank once minutes and era are removed."""
    row = con.execute(
        """
        WITH r AS (
            SELECT Player, Year,
                   RANK() OVER (ORDER BY PTS DESC) raw_rank,
                   RANK() OVER (ORDER BY pts_36_z DESC) z_rank
            FROM player_era_adjusted
        )
        SELECT raw_rank, z_rank FROM r WHERE Player = 'Wilt Chamberlain*' AND Year = 1962
        """
    ).fetchone()
    assert row[0] == 1
    assert row[1] == 49


def test_possessions_only_from_1978(con):
    early = con.execute(
        f"SELECT COUNT(*) FROM player_rates WHERE Year < {POSSESSION_FIRST_SEASON} "
        "AND player_poss IS NOT NULL"
    ).fetchone()[0]
    assert early == 0


def test_jordan_career_metrics(con):
    row = con.execute(
        """
        SELECT seasons, ROUND(pts_per_100_poss, 1), ROUND(career_ts, 3)
        FROM career_rates WHERE Player = 'Michael Jordan*'
        """
    ).fetchone()
    assert row == (15, 103.1, 0.569)


def test_cohort_eligibility(con):
    counts = con.execute(
        "SELECT COUNT(*), MIN(seasons), MIN(career_mp) FROM career_rates"
    ).fetchone()
    assert counts[0] == 1387
    assert counts[1] >= 3
    assert counts[2] >= 3000


def test_assist_leader_sane(con):
    row = con.execute(
        """
        SELECT Player, ROUND(ast_per_100_poss, 1)
        FROM career_rates ORDER BY ast_per_100_poss DESC LIMIT 1
        """
    ).fetchone()
    assert row[0] == "Sidney Lowe"
    assert 85.0 <= row[1] <= 95.0


def test_stockton_top5_playmakers(con):
    rank = con.execute(
        """
        WITH r AS (SELECT Player, RANK() OVER (ORDER BY ast_per_100_poss DESC) rk
                   FROM career_rates)
        SELECT rk FROM r WHERE Player = 'John Stockton*'
        """
    ).fetchone()[0]
    assert rank <= 5
