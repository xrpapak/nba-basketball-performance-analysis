"""Figures must regenerate cleanly and carry the data they claim."""

from __future__ import annotations

import pandas as pd

import src.make_plots as mp


def _era_frames_from_db(con):
    return mp._era_frames(con)


def _cohort(con):
    from src.classify_clusters import fit, load_cohort
    return fit(load_cohort(con))[0]


def test_era_frames_shape_and_span(con):
    season, decade = _era_frames_from_db(con)
    # league baselines need 200+ MP seasons; the first qualifying season is 1952
    assert season["Year"].min() == 1952 and season["Year"].max() == 2017
    assert len(decade) == 7  # 1950s (from 1952)..2010s
    assert season["scoring_index"].between(0.7, 1.3).all()
    assert (season["lg_pts_per_36"] > 0).all()
    assert season["pts_per_player"].notna().all()


def test_scoring_index_extremes_match_reported(con):
    season, _ = _era_frames_from_db(con)
    lo = season.loc[season["scoring_index"].idxmin()]
    hi = season.loc[season["scoring_index"].idxmax()]
    # README: hardest 1954 (0.795), easiest 1967 (1.158)
    assert int(lo["Year"]) == 1954 and abs(lo["scoring_index"] - 0.795) < 0.005
    assert int(hi["Year"]) == 1967 and abs(hi["scoring_index"] - 1.158) < 0.005


def test_era_curves_writes_png(tmp_path, con, monkeypatch):
    out = tmp_path / "era_curves.png"
    monkeypatch.setattr(mp, "ERA_CURVES_PNG", out)
    season, _ = _era_frames_from_db(con)
    mp.plot_era_curves(season)
    assert out.exists() and out.stat().st_size > 10_000


def test_era_decades_writes_png(tmp_path, con, monkeypatch):
    out = tmp_path / "era_decades.png"
    monkeypatch.setattr(mp, "ERA_DECADES_PNG", out)
    _season, decade = _era_frames_from_db(con)
    mp.plot_era_decades(decade)
    assert out.exists() and out.stat().st_size > 5_000


def test_cluster_scatter_writes_png(tmp_path, con, monkeypatch):
    out = tmp_path / "scatter.png"
    cohort = _cohort(con)
    mp.plot_cluster_scatter(
        cohort, "pts_per_100_poss", "ast_per_100_poss", out,
        "t", ["Magic Johnson*"], {})
    assert out.exists() and out.stat().st_size > 10_000


def test_landmark_players_present_in_cohort(con):
    cohort = _cohort(con).set_index("Player")
    for p in ["Michael Jordan*", "Magic Johnson*", "Dennis Rodman*",
              "Steve Nash", "John Stockton*", "Hakeem Olajuwon*"]:
        assert p in cohort.index, f"annotated player missing: {p}"


def test_scatter_columns_exist(con):
    # feature columns the plots depend on must survive in career_rates output
    cohort = _cohort(con)
    for col in ["pts_per_100_poss", "ast_per_100_poss", "trb_per_100_poss",
                "defense_per_100_poss", "cluster", "cluster_name"]:
        assert col in cohort.columns
    assert cohort["cluster"].nunique() == 3
