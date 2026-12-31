"""Era-adjusted career clustering (Phase 2 classification).

Replaces the hard-coded CASE thresholds of sql/05_player_classification.sql,
which labelled 98.6% of career players "Role Player" and classified Kevin
Durant as one. Players are clustered on five era-free, possession-based career
rates (see the build_db.py notes on why the Oliver formula is not used per
player):

    pts_per_100_poss, ast_per_100_poss, trb_per_100_poss,
    defense_per_100_poss, tov_per_100_poss

plus true shooting, all standardised. Features exist from 1978 onward, so the
eligible cohort is roughly 1.4k players.

Outputs:
    reports/clusters.csv   one row per player with cluster assignment
    reports/clusters.md    k selection, centroids, stability, profile labels

Run with `make clusters` or `python -m src.classify_clusters`.
"""

from __future__ import annotations

import sys

import duckdb
import numpy as np
import pandas as pd
from sklearn.cluster import KMeans
from sklearn.metrics import (
    calinski_harabasz_score,
    completeness_score,
    silhouette_score,
)

from src.config import (
    CLUSTER_K_RANGE,
    CLUSTER_MIN_MP,
    CLUSTER_MIN_SEASONS,
    CLUSTER_OUTPUT,
    CLUSTER_REPORT,
    CLUSTER_SEED,
    CLUSTER_STABILITY_SEEDS,
    DB_PATH,
)

FEATURES = [
    "pts_per_100_poss",
    "ast_per_100_poss",
    "trb_per_100_poss",
    "defense_per_100_poss",
    "tov_per_100_poss",
    "career_ts",
]

# Human-readable label derived from the signed deviation of each centroid
# coordinate from the cohort mean (in SD units). The highest axis names the
# archetype; ties are broken by the order below.
AXIS_LABELS = {
    "pts_per_100_poss": "Scorer",
    "ast_per_100_poss": "Playmaker",
    "trb_per_100_poss": "Rebounder",
    "defense_per_100_poss": "Defender",
    "career_ts": "Efficient finisher",
    "tov_per_100_poss": "High-turnover",
}


def load_cohort(con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    frame = con.execute(
        f"""
        SELECT Player, seasons, career_mp, career_pts,
               {', '.join(FEATURES)}
        FROM career_rates
        ORDER BY Player
        """
    ).df()
    assert len(frame) > 0, "career cohort empty"
    assert frame[FEATURES].notna().all().all(), "NaN features in cohort"
    return frame


def standardise(frame: pd.DataFrame) -> np.ndarray:
    matrix = frame[FEATURES].to_numpy(dtype=float)
    mu = matrix.mean(axis=0)
    sd = matrix.std(axis=0)
    return (matrix - mu) / sd


def choose_k(z: np.ndarray) -> tuple[int, pd.DataFrame]:
    """Pick k by silhouette within the allowed range (k>=2 by definition)."""
    rows = []
    for k in range(CLUSTER_K_RANGE[0], CLUSTER_K_RANGE[1] + 1):
        model = KMeans(n_clusters=k, n_init=10, random_state=CLUSTER_SEED)
        labels = model.fit_predict(z)
        score = silhouette_score(z, labels)
        ch = calinski_harabasz_score(z, labels)
        rows.append({"k": k, "silhouette": round(score, 4),
                     "calinski_harabasz": round(ch, 2),
                     "inertia": round(model.inertia_, 2)})
    table = pd.DataFrame(rows)
    best_k = int(table.loc[table["silhouette"].idxmax(), "k"])
    return best_k, table


def stability(z: np.ndarray, k: int) -> dict:
    """Re-fit with several seeds; report spread of k-means assignments vs the
    reference seed via A-mutual-information style completeness."""
    reference = KMeans(n_clusters=k, n_init=10,
                       random_state=CLUSTER_SEED).fit_predict(z)
    scores = []
    for seed in CLUSTER_STABILITY_SEEDS:
        labels = KMeans(n_clusters=k, n_init=10, random_state=seed).fit_predict(z)
        scores.append(round(completeness_score(reference, labels), 4))
    return {"reference_seed": CLUSTER_SEED, "seeds": list(CLUSTER_STABILITY_SEEDS),
            "completeness": scores, "min": min(scores)}


def label_clusters(labels: np.ndarray, z: np.ndarray,
                   frame: pd.DataFrame) -> tuple[pd.DataFrame, dict[int, str], pd.DataFrame]:
    centroids = pd.DataFrame(z, columns=FEATURES).groupby(labels).mean()
    centroids.index.name = "cluster"
    names = {}
    for cluster_id, row in centroids.iterrows():
        best_axis = row.idxmax()
        best_value = row.max()
        if best_value < 0.35:
            names[int(cluster_id)] = "Utilitarian"
        elif best_axis == "tov_per_100_poss":
            names[int(cluster_id)] = "High-turnover"
        else:
            names[int(cluster_id)] = AXIS_LABELS[best_axis]
    centroids["profile"] = [names[c] for c in centroids.index]
    raw = frame.groupby(labels)[FEATURES + ["career_mp", "career_pts"]].mean()
    raw.index.name = "cluster"
    return centroids, names, raw


def fit(frame: pd.DataFrame):
    """One-call entry: standardise, choose k, fit, label. Returns
    (players, stability, k_table, centroids, raw_means, names).

    Cluster ids are canonicalised (profile name order, then centroid size)
    because sklearn's component numbering carries no stability guarantee;
    the human-readable profile name remains the stable identity.
    """
    z = standardise(frame)
    k, ktable = choose_k(z)
    stab = stability(z, k)
    model = KMeans(n_clusters=k, n_init=10, random_state=CLUSTER_SEED)
    labels = model.fit_predict(z)
    centroids, names, raw_means = label_clusters(labels, z, frame)

    seen: dict[str, int] = {}
    ordered = sorted(
        centroids.index,
        key=lambda i: (names[int(i)], -raw_means.loc[i, "career_mp"]),
    )
    canon: dict[int, int] = {}
    new_names: dict[int, str] = {}
    for pos, cid in enumerate(ordered):
        base = names[int(cid)]
        count = seen.get(base, 0) + 1
        seen[base] = count
        canon[int(cid)] = pos
        new_names[pos] = base if count == 1 else f"{base} {count}"
    labels = np.array([canon[int(i)] for i in labels])
    centroids = centroids.rename(index=canon).sort_index()
    raw_means = raw_means.rename(index=canon).sort_index()

    out = frame.copy()
    out["cluster"] = labels
    out["cluster_name"] = out["cluster"].map(new_names)
    return out, stab, ktable, centroids, raw_means, new_names


def main() -> int:
    if not DB_PATH.exists():
        print(f"database not found at {DB_PATH}; run `make db` first", file=sys.stderr)
        return 2
    con = duckdb.connect(str(DB_PATH), read_only=True)
    frame = load_cohort(con)
    con.close()
    print(f"cohort: {len(frame)} players "
          f"(>= {CLUSTER_MIN_SEASONS} seasons, >= {CLUSTER_MIN_MP:,} career MP, "
          "1978-2017 only)")

    out, stab, ktable, centroids, raw_means, names = fit(frame)
    k = int(out["cluster"].nunique())
    labels = out["cluster"].to_numpy()

    print("k selection (silhouette):")
    print(ktable.to_string(index=False))
    print(f"stability across seeds: {stab['completeness']}  min={stab['min']}")

    out.to_csv(CLUSTER_OUTPUT, index=False)

    counts = out["cluster_name"].value_counts()
    lines = [
        "# Career Clustering (Phase 2)",
        "",
        "Generated by `make clusters`. Do not edit by hand.",
        "",
        f"- Cohort: **{len(out)}** players, 1978-2017 seasons "
        f"(>= {CLUSTER_MIN_SEASONS} seasons, >= {CLUSTER_MIN_MP:,} career MP)",
        f"- Features (standardised): {', '.join(FEATURES)}",
        f"- Chosen k: **{k}** (max silhouette, {ktable['silhouette'].max()})",
        f"- Seed stability: completeness vs reference >= {stab['min']}",
        "",
        "## Cluster centroids (standardised units)",
        "",
        "| Cluster | Profile | Players | " + " | ".join(FEATURES) + " |",
        "|---|---|---|" + "---|" * len(FEATURES),
    ]
    for cluster_id, row in centroids.iterrows():
        n = int((labels == cluster_id).sum())
        cells = " | ".join(f"{row[f]:+.2f}" for f in FEATURES)
        lines.append(f"| {cluster_id} | {row['profile']} | {n} | {cells} |")

    lines += [
        "",
        "## Cluster means in raw units",
        "",
        "| Cluster | Players | pts/100 poss | ast/100 | trb/100 | "
        "def+ | tov | TS% | career MP |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for cluster_id, row in raw_means.iterrows():
        cells = (f"{row['pts_per_100_poss']:.1f} | "
                 f"{row['ast_per_100_poss']:.1f} | "
                 f"{row['trb_per_100_poss']:.1f} | "
                 f"{row['defense_per_100_poss']:.1f} | "
                 f"{row['tov_per_100_poss']:.1f} | "
                 f"{row['career_ts']:.3f} | "
                 f"{row['career_mp']:,.0f}")
        lines.append(f"| {names[int(cluster_id)]} | "
                     f"{int((labels == cluster_id).sum())} | {cells} |")

    lines += [
        "",
        "## Cluster sizes",
        "",
        "| Cluster name | Players | Share |",
        "|---|---|---|",
    ]
    for name, n in counts.items():
        lines.append(f"| {name} | {n} | {100.0 * n / len(out):.1f}% |")

    lines += [
        "",
        "## Notable assignments",
        "",
    ]
    notable = ["Michael Jordan*", "LeBron James", "Magic Johnson*",
               "Hakeem Olajuwon*", "Dennis Rodman*", "Steve Nash",
               "Shaquille O'Neal*", "Allen Iverson*"]
    lines.append("| Player | Cluster | pts/100 | ast/100 | trb/100 |")
    lines.append("|---|---|---|---|---|")
    for p in notable:
        row = out[out["Player"] == p]
        if len(row):
            r = row.iloc[0]
            lines.append(f"| {p.replace('*', '')} | {r['cluster_name']} | "
                         f"{r['pts_per_100_poss']:.1f} | "
                         f"{r['ast_per_100_poss']:.1f} | "
                         f"{r['trb_per_100_poss']:.1f} |")
    lines.append("")

    CLUSTER_REPORT.write_text("\n".join(lines), encoding="utf-8")
    print(f"\nwrote {CLUSTER_OUTPUT}")
    print(f"wrote {CLUSTER_REPORT}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
