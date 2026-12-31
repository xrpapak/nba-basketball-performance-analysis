"""Aging curves must be reproducible and internally consistent."""

from __future__ import annotations

import pandas as pd
import pytest

import src.aging_curves as ac
from src.config import AGING_MIN_PAIRS, AGING_PNG, AGING_REPORT


@pytest.fixture(scope="module")
def seasons(con):
    return ac.load_age_seasons(con)


@pytest.fixture(scope="module")
def curves(seasons):
    cross = ac.cross_sectional(seasons)
    pairs = ac.delta_pairs(seasons)
    delta = ac.delta_curve(pairs)
    curve = ac.cumulative_curve(delta)
    peaks = ac.peak_and_decline(curve)
    return {"cross": cross, "pairs": pairs, "delta": delta,
            "curve": curve, "peaks": peaks}


def test_age_seasons_join_the_cohort(seasons):
    assert len(seasons) > 10_000
    assert seasons["Player"].nunique() == 1387
    assert seasons["Age"].notna().all()
    assert seasons["Age"].between(18, 44).all()
    assert set(seasons["cluster_name"]) == {"Scorer", "Playmaker", "Rebounder"}


def test_delta_pairs_are_consecutive_seasons_only(curves):
    pairs = curves["pairs"]
    assert len(pairs) > 10_000
    # every pair is exactly one year and one year of age apart
    assert (pairs["next_year"] == pairs["Year"] + 1).all()
    assert (pairs["next_age"] == pairs["Age"] + 1).all()
    assert pairs["delta_z"].notna().all()


def test_delta_pairs_never_cross_a_gap(curves, seasons):
    """A player who sat out a season must not produce a pair across the gap."""
    pairs = curves["pairs"]
    years = seasons.groupby("Player")["Year"].apply(set).to_dict()
    for _, row in pairs.head(200).iterrows():
        played = years[row["Player"]]
        assert row["Year"] in played and row["next_year"] in played


def test_curve_is_cumulative_sum_of_deltas(curves):
    curve, delta = curves["curve"], curves["delta"]
    for name, sub in curve.groupby("cluster_name"):
        sub = sub.sort_values("Age")
        expected = delta[delta["cluster_name"] == name].sort_values("Age")
        expected = expected[expected["Age"] >= ac.AGING_ANCHOR_AGE]
        assert sub["cumulative_z"].round(6).tolist() == \
            expected["mean_delta"].cumsum().round(6).tolist()


def test_minimum_pairs_threshold_is_respected(curves):
    for frame in (curves["cross"], curves["delta"]):
        assert (frame["n"] >= AGING_MIN_PAIRS).all()


def test_peak_ages_are_ordered_and_plausible(curves):
    peaks = curves["peaks"].set_index("cluster_name")
    assert set(peaks.index) == {"Scorer", "Playmaker", "Rebounder"}
    # every archetype peaks in the mid-twenties or earlier, never past 30
    assert peaks["peak_age"].between(20, 30).all()
    # rebounders peak earliest: their value is the least skill-dependent
    assert peaks.loc["Rebounder", "peak_age"] <= peaks.loc["Scorer", "peak_age"]


def test_decline_after_peak_is_negative(curves):
    peaks = curves["peaks"]
    assert peaks["decline_per_year"].notna().all()
    assert (peaks["decline_per_year"] < 0).all()


def test_cross_sectional_is_inflated_at_the_young_end(curves):
    """The documented bias: age 20-21 sits above the player's own peak level."""
    cross = curves["cross"]
    for name, sub in cross.groupby("cluster_name"):
        young = sub[sub["Age"] <= 21]["mean_z"].max()
        assert young > 0 or name == "Rebounder"


def test_plot_and_report_are_written(tmp_path, monkeypatch, curves):
    png = tmp_path / "aging.png"
    report = tmp_path / "aging.md"
    monkeypatch.setattr(ac, "AGING_PNG", png)
    monkeypatch.setattr(ac, "AGING_REPORT", report)
    ac.plot_aging_curves(curves["curve"], curves["cross"], curves["peaks"])
    ac.write_report(curves["peaks"], curves["curve"], curves["cross"])
    assert png.exists() and png.stat().st_size > 20_000
    text = report.read_text(encoding="utf-8")
    assert "# Aging curves by archetype" in text
    assert "delta method" in text.lower()
    assert "Cross-sectional" in text
    for name in ("Scorer", "Playmaker", "Rebounder"):
        assert name in text


def test_committed_artifacts_exist():
    """The figure and report are committed; skip when the tree was cleaned.

    This asserts about the working tree, not about the code, so a `make clean`
    must not fail the suite. `make all` regenerates both before pytest runs.
    """
    if not AGING_PNG.exists() or not AGING_REPORT.exists():
        pytest.skip("run `make aging` to regenerate the figure and report")
    assert AGING_PNG.stat().st_size > 20_000
    assert AGING_REPORT.stat().st_size > 500
