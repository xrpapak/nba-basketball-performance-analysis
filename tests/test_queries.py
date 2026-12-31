"""Every query in sql/ must execute, and the corrected numbers must hold."""

from __future__ import annotations

import pytest

from src.config import SQL_DIR
from src.run_queries import split_statements

SQL_FILES = sorted(SQL_DIR.glob("*.sql"))


def _run_all(con, path):
    statements = split_statements(path.read_text(encoding="utf-8"))
    assert statements, f"{path.name} contains no statements"
    frames = [con.execute(statement).df() for statement in statements]
    return frames


@pytest.mark.parametrize("path", SQL_FILES, ids=[p.name for p in SQL_FILES])
def test_sql_file_executes(con, path):
    frames = _run_all(con, path)
    assert len(frames) >= 1
    for frame in frames:
        assert len(frame.columns) >= 1


def test_sql_directory_is_not_empty():
    assert SQL_FILES, f"no .sql files in {SQL_DIR}"


def test_total_players(con):
    value = con.execute("SELECT COUNT(DISTINCT Player) FROM season_stats").fetchone()[0]
    assert value == 3921


def test_veteran_players(con):
    value = con.execute(
        """
        SELECT COUNT(*) FROM (
            SELECT Player FROM season_stats
            GROUP BY Player HAVING COUNT(DISTINCT Year) > 10
        )
        """
    ).fetchone()[0]
    assert value == 620


def test_avg_age_first_season(con):
    value = con.execute(
        """
        WITH first_appearance AS (
            SELECT Player, MIN(Year) AS first_year FROM season_stats GROUP BY Player
        )
        SELECT ROUND(AVG(f.first_year - p.born), 2)
        FROM first_appearance f JOIN players p USING (Player)
        WHERE p.born IS NOT NULL
        """
    ).fetchone()[0]
    assert float(value) == 24.95


def test_classification_excludes_tot(con):
    """The TOT fix: 28 All-Arounders and 4 Scorers, not 33 and 5."""
    frame = _run_all(con, SQL_DIR / "05_player_classification.sql")[0]
    counts = dict(zip(frame["player_type"], frame["count_players"]))
    assert counts["All-Arounder"] == 28
    assert counts["Scorer"] == 4
    assert sum(counts.values()) == 3818


def test_classification_with_tot_would_double_count(con):
    """Guards the regression: including TOT inflates both categories."""
    value = con.execute(
        """
        WITH totals AS (
            SELECT Player, SUM(PTS) pts, SUM(AST) ast, SUM(TRB) reb
            FROM season_stats
            WHERE PTS IS NOT NULL AND AST IS NOT NULL AND TRB IS NOT NULL
            GROUP BY Player
        )
        SELECT COUNT(*) FROM totals
        WHERE pts >= 15000 AND ast >= 4000 AND reb >= 5000
        """
    ).fetchone()[0]
    assert value == 33


def test_top_scorer_share_is_a_share(con):
    frame = _run_all(con, SQL_DIR / "03_team_scoring.sql")[2]
    assert frame["pct_of_team_score"].between(0, 100).all()
    assert frame["top_player_pts"].le(frame["team_pts"]).all()


def test_decline_query_is_self_contained(con):
    """Query 16 used to reference an undefined CTE and could not run."""
    frames = _run_all(con, SQL_DIR / "04_advanced_analysis.sql")
    decline = frames[2]
    assert len(decline) == 10
    assert (decline["pts_diff"] < 0).all()
