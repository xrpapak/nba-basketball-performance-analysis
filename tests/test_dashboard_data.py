"""The dashboard's data layer must agree with the CLI pipeline."""

from __future__ import annotations

import pytest

import src.dashboard_data as dd


def test_connect_requires_existing_db(tmp_path):
    with pytest.raises(FileNotFoundError):
        dd.connect(tmp_path / "missing.duckdb")


def test_era_seasons_span_and_columns(con):
    frame = dd.era_seasons(con)
    assert frame["Year"].min() == 1952 and frame["Year"].max() == 2017
    for col in ["lg_pts_per_36", "scoring_index", "pts_per_player", "avg_mp"]:
        assert col in frame.columns
    assert frame["scoring_index"].between(0.7, 1.3).all()


def test_era_decades_has_seven_decades(con):
    frame = dd.era_decades(con)
    assert len(frame) == 7
    assert frame["seasons"].sum() == len(dd.era_seasons(con))


def test_volume_uses_the_canonical_definition(con):
    """pts_per_player = SUM(PTS)/COUNT(DISTINCT Player) over season_stats_team.

    Pinned because three different definitions once coexisted: the TOT-inclusive
    one double counts traded players, and a ratio of decade sums inflates the
    decade figure roughly tenfold.
    """
    frame = dd.era_seasons(con).set_index("Year")
    canonical = con.execute(
        """
        SELECT Year, SUM(PTS) / COUNT(DISTINCT Player) AS v
        FROM season_stats_team WHERE PTS IS NOT NULL GROUP BY Year
        """
    ).df().set_index("Year")["v"]
    for year in (1961, 1996, 2017):
        assert frame.loc[year, "pts_per_player"] == pytest.approx(canonical[year])

    # the TOT-inclusive definition is materially different, not a rounding gap
    tot_inclusive = con.execute(
        """
        SELECT SUM(PTS) / COUNT(*) AS v FROM season_stats WHERE Year = 2017
        """
    ).fetchone()[0]
    assert abs(frame.loc[2017, "pts_per_player"] - tot_inclusive) > 20


def test_volume_by_decade_is_mean_of_yearly_ratios(con):
    """A decade must average the yearly values, never divide decade sums."""
    decades = dd.volume_by_decade(con).set_index("decade")
    yearly = dd.era_seasons(con)
    yearly["decade"] = (yearly["Year"] // 10) * 10
    expected = yearly.groupby("decade")["pts_per_player"].mean()
    # era_seasons starts at 1952 (league baselines need 200+ MP seasons), so the
    # 1950s decade covers 8 years there and 10 in volume_by_decade: compare the
    # decades both cover in full.
    for decade, value in expected.items():
        if decade == 1950:
            continue
        assert decades.loc[decade, "pts_per_player"] == pytest.approx(value)
    # the ratio-of-decade-sums bug produced ~2343 for the 1960s
    assert decades.loc[1960, "pts_per_player"] < 1000


def test_figures_and_dashboard_share_one_volume_definition(con):
    """make_plots must not compute its own pts_per_player."""
    from src.make_plots import _era_frames

    season, _decade = _era_frames(con)
    dashboard = dd.era_seasons(con)
    assert season["pts_per_player"].tolist() == pytest.approx(
        dashboard["pts_per_player"].tolist()
    )


def test_era_extremes_match_readme(con):
    ext = dd.era_extremes(con)
    assert ext["hardest"]["year"] == 1954
    assert abs(ext["hardest"]["index"] - 0.795) < 0.005
    assert ext["easiest"]["year"] == 1967
    assert abs(ext["easiest"]["index"] - 1.158) < 0.005


def test_season_leaders_are_ordered_and_qualified(con):
    frame = dd.season_leaders(con, 2013, "pts_per_36", 10)
    assert len(frame) == 10
    assert frame["pts_per_36"].is_monotonic_decreasing
    assert (frame["MP"] >= 200).all()


def test_season_leaders_rejects_unknown_rate(con):
    with pytest.raises(ValueError):
        dd.season_leaders(con, 2013, "not_a_rate")


def test_search_players_is_case_insensitive(con):
    lower = dd.search_players(con, "jordan")
    upper = dd.search_players(con, "JORDAN")
    assert not lower.empty
    assert lower["Player"].tolist() == upper["Player"].tolist()
    assert "Michael Jordan*" in lower["Player"].tolist()


def test_player_seasons_returns_full_career(con):
    hist = dd.player_seasons(con, "Michael Jordan*")
    assert len(hist) == 15  # 1985-1998, 2002-2003
    assert hist["Year"].is_monotonic_increasing
    assert hist["pts_36_z"].notna().all()


def test_cluster_cohort_matches_pipeline_counts(con):
    cohort = dd.cluster_cohort(con)
    assert len(cohort) == 1387
    counts = cohort["cluster_name"].value_counts().to_dict()
    assert counts == {"Scorer": 751, "Playmaker": 323, "Rebounder": 313}


def test_cluster_summary_shares_sum_to_cohort(con):
    cohort = dd.cluster_cohort(con)
    summary = dd.cluster_summary(cohort)
    assert summary["n"].sum() == len(cohort)
    assert summary["n"].is_monotonic_decreasing
    assert set(summary["cluster_name"]) == {"Scorer", "Playmaker", "Rebounder"}


def test_cluster_members_are_sorted_by_career_minutes(con):
    cohort = dd.cluster_cohort(con)
    members = dd.cluster_members(cohort, "Rebounder")
    assert len(members) == 313
    assert members["career_mp"].is_monotonic_decreasing
    assert "Dennis Rodman*" in members["Player"].tolist()


def test_quality_results_cover_all_checks(con):
    frame = dd.quality_results(con)
    assert len(frame) == 15
    assert set(frame["severity"]) == {"error", "warning"}
    assert frame["passed"].all()


def test_aging_frames_match_the_cli_report(con):
    """The dashboard tab must read the same numbers as reports/aging_curves.md."""
    frames = dd.aging_frames(con)
    assert set(frames) == {"curve", "cross", "delta", "peaks", "pairs"}
    peaks = frames["peaks"].set_index("cluster_name")
    assert set(peaks.index) == {"Scorer", "Playmaker", "Rebounder"}
    assert peaks.loc["Rebounder", "peak_age"] == 21
    assert peaks.loc["Scorer", "peak_age"] == 24
    assert peaks.loc["Playmaker", "peak_age"] == 24
    assert (peaks["decline_per_year"] < 0).all()
    assert len(frames["pairs"]) > 10_000
    assert frames["curve"]["cumulative_z"].notna().all()


def test_streamlit_app_renders_without_exception():
    """Smoke-test the real app: it must build all four tabs cleanly."""
    pytest.importorskip("streamlit")
    from streamlit.testing.v1 import AppTest

    from src.config import PROJECT_ROOT

    app_path = PROJECT_ROOT / "dashboard" / "app.py"
    app = AppTest.from_file(str(app_path), default_timeout=180).run()
    assert not app.exception, [e.value for e in app.exception]
    assert [t.label for t in app.tabs] == [
        "Era explorer", "Player explorer", "Archetypes", "Aging", "Data quality",
    ]
    assert len(app.dataframe) >= 5
