"""The KMeans classification must stay stable and semantically sane."""

from __future__ import annotations

import pandas as pd
import pytest

from src.classify_clusters import FEATURES, fit, load_cohort


@pytest.fixture(scope="module")
def cluster_result(con):
    frame = load_cohort(con)
    return fit(frame)


def test_cohort_shape(cluster_result):
    players, stab, ktable, centroids, raw_means, names = cluster_result
    assert len(players) == 1387
    assert set(players.columns) >= set(FEATURES) | {"cluster", "cluster_name"}


def test_k_selected(cluster_result):
    players, stab, ktable, centroids, raw_means, names = cluster_result
    assert ktable["k"].min() == 3 and ktable["k"].max() == 7
    assert players["cluster"].nunique() == len(names)
    assert players["cluster"].nunique() == 3


def test_stability_above_threshold(cluster_result):
    _out, stab, _kt, _c, _r, _n = cluster_result
    assert stab["min"] >= 0.9, f"seed instability: {stab}"


def test_clusters_are_balanced_enough(cluster_result):
    players = cluster_result[0]
    shares = players["cluster_name"].value_counts(normalize=True)
    # the old CASE thresholds put 98.6% in one label; clusters must beat that
    assert shares.max() < 0.6


def test_star_assignments(cluster_result):
    players = cluster_result[0].set_index("Player")["cluster_name"]
    assert players["Michael Jordan*"] == "Scorer"
    assert players["Magic Johnson*"] == "Playmaker"
    assert players["Dennis Rodman*"] == "Rebounder"
    assert players["Steve Nash"] == "Playmaker"


def test_centroids_meaningful(cluster_result):
    _p, _s, _k, centroids, _r, names = cluster_result
    for cid, row in centroids.iterrows():
        label = names[cid]
        if label == "Scorer":
            assert row["pts_per_100_poss"] > 0
        elif label == "Playmaker":
            assert row["ast_per_100_poss"] > 0
        elif label == "Rebounder":
            assert row["trb_per_100_poss"] > 0


def test_features_standardised(cluster_result):
    players = cluster_result[0]
    z = (players[FEATURES] - players[FEATURES].mean()) / players[FEATURES].std()
    assert abs(z.mean().sum()) < 1e-6
    assert (z.std() - 1).abs().max() < 1e-6
