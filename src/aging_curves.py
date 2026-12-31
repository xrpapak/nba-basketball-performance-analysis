"""Aging curves per career archetype (Phase 5).

Two estimators, because they answer different questions and disagree for a
reason worth showing:

  cross-sectional  mean era-adjusted PTS/36 z-score by age. Cheap, but biased:
                   at 20 only exceptional players get minutes, so the young end
                   is inflated by selection, not by talent.

  delta method     for every player with two consecutive seasons, the change in
                   z-score from age a to a+1, averaged by age. Each player is
                   his own control, so survivorship no longer drives the shape.
                   The cumulative sum of those deltas is the aging curve, and
                   its maximum is the peak age.

The delta curve is the headline; the cross-sectional one is plotted beside it so
the bias is visible rather than hidden.

Run with `make aging` or `python -m src.aging_curves`.
"""

from __future__ import annotations

import sys

import duckdb
import matplotlib

matplotlib.use("Agg")  # no display on CI / headless machines
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

from src.classify_clusters import fit, load_cohort  # noqa: E402
from src.config import (  # noqa: E402
    AGING_ANCHOR_AGE,
    AGING_MIN_MP,
    AGING_MIN_PAIRS,
    AGING_PNG,
    AGING_REPORT,
    DB_PATH,
    ensure_dirs,
)
from src.make_plots import CLUSTER_COLORS, PLOT_STYLE  # noqa: E402

ARCHETYPES = ["Scorer", "Playmaker", "Rebounder"]

# Stable colour per archetype regardless of cluster id ordering.
ARCHETYPE_COLORS = {"Scorer": CLUSTER_COLORS[0], "Playmaker": CLUSTER_COLORS[1],
                    "Rebounder": CLUSTER_COLORS[2]}

# Per-archetype label placement, so the peak annotations never collide with the
# suptitle or with each other.
PEAK_LABEL_OFFSETS = {"Scorer": (14, -14), "Playmaker": (-10, -34),
                      "Rebounder": (10, 10)}


def load_age_seasons(con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    """Player-seasons with an age, joined to their career archetype."""
    cohort = fit(load_cohort(con))[0][["Player", "cluster_name"]]
    seasons = con.execute(
        f"""
        SELECT Player, Year, Age, MP, pts_per_36, pts_36_z
        FROM player_era_adjusted
        WHERE Age IS NOT NULL AND MP >= {AGING_MIN_MP}
        """
    ).df()
    merged = seasons.merge(cohort, on="Player", how="inner")
    assert len(merged) > 0, "no player-seasons joined to the cohort"
    return merged.sort_values(["Player", "Year"]).reset_index(drop=True)


def cross_sectional(frame: pd.DataFrame) -> pd.DataFrame:
    """Mean z-score by age and archetype, with the sample behind each point."""
    out = (frame.groupby(["cluster_name", "Age"])
           .agg(n=("Player", "size"), mean_z=("pts_36_z", "mean"))
           .reset_index())
    return out[out["n"] >= AGING_MIN_PAIRS].sort_values(["cluster_name", "Age"])


def delta_pairs(frame: pd.DataFrame) -> pd.DataFrame:
    """Consecutive-season changes: one row per player-transition."""
    shifted = frame.copy()
    for col, name in [("Age", "next_age"), ("Year", "next_year"),
                      ("pts_36_z", "next_z")]:
        shifted[name] = shifted.groupby("Player")[col].shift(-1)
    pairs = shifted[
        (shifted["next_year"] == shifted["Year"] + 1)
        & (shifted["next_age"] == shifted["Age"] + 1)
    ].copy()
    pairs["delta_z"] = pairs["next_z"] - pairs["pts_36_z"]
    return pairs.dropna(subset=["delta_z"]).reset_index(drop=True)


def delta_curve(pairs: pd.DataFrame) -> pd.DataFrame:
    """Mean year-over-year change by age and archetype."""
    out = (pairs.groupby(["cluster_name", "Age"])
           .agg(n=("delta_z", "size"), mean_delta=("delta_z", "mean"))
           .reset_index())
    return out[out["n"] >= AGING_MIN_PAIRS].sort_values(["cluster_name", "Age"])


def cumulative_curve(delta: pd.DataFrame,
                     anchor_age: int = AGING_ANCHOR_AGE) -> pd.DataFrame:
    """Cumulate the deltas into a level curve, anchored at `anchor_age` = 0."""
    frames = []
    for name, sub in delta.groupby("cluster_name"):
        sub = sub.sort_values("Age")
        sub = sub[sub["Age"] >= anchor_age].copy()
        if sub.empty:
            continue
        sub["cumulative_z"] = sub["mean_delta"].cumsum()
        sub["cluster_name"] = name
        frames.append(sub)
    assert frames, "no archetype had enough pairs to build a curve"
    return pd.concat(frames, ignore_index=True)


def peak_and_decline(curve: pd.DataFrame) -> pd.DataFrame:
    """Peak age per archetype plus the post-peak slope in SD per year."""
    rows = []
    for name, sub in curve.groupby("cluster_name"):
        sub = sub.sort_values("Age")
        peak = sub.loc[sub["cumulative_z"].idxmax()]
        after = sub[sub["Age"] > peak["Age"]]
        slope = None
        if len(after) >= 3:
            slope = float(
                (after["cumulative_z"].iloc[-1] - peak["cumulative_z"])
                / (after["Age"].iloc[-1] - peak["Age"])
            )
        rows.append({
            "cluster_name": name,
            "peak_age": int(peak["Age"]),
            "peak_z": round(float(peak["cumulative_z"]), 3),
            "decline_per_year": None if slope is None else round(slope, 3),
            "pairs": int(sub["n"].sum()),
        })
    return pd.DataFrame(rows).sort_values("peak_age")


def plot_aging_curves(curve: pd.DataFrame, cross: pd.DataFrame,
                      peaks: pd.DataFrame) -> None:
    fig, axes = plt.subplots(1, 2, figsize=(11.5, 4.8))

    ax = axes[0]
    for name in ARCHETYPES:
        sub = curve[curve["cluster_name"] == name]
        if sub.empty:
            continue
        ax.plot(sub["Age"], sub["cumulative_z"], marker="o", markersize=3.5,
                linewidth=2, color=ARCHETYPE_COLORS[name], label=name)
        peak = peaks[peaks["cluster_name"] == name]
        if not peak.empty:
            age = int(peak["peak_age"].iloc[0])
            z = float(peak["peak_z"].iloc[0])
            ax.scatter([age], [z], s=110, marker="*", zorder=5,
                       color=ARCHETYPE_COLORS[name], edgecolors="white",
                       linewidths=0.8)
            dx, dy = PEAK_LABEL_OFFSETS.get(name, (0, 12))
            ax.annotate(f"{name} peaks {age}", (age, z), xytext=(dx, dy),
                        textcoords="offset points",
                        ha="left" if dx > 0 else "right" if dx < 0 else "center",
                        fontsize=8.5, color=ARCHETYPE_COLORS[name],
                        fontweight="bold")
    ax.axhline(0, color="#999999", linewidth=0.8, linestyle="--")
    ax.set_xlabel("Age")
    ax.set_ylabel("Cumulative era-adjusted PTS/36 (SD, anchored at 20)")
    ax.set_title("Delta method: within-player change, no selection bias",
                 fontsize=11, loc="left")
    ax.legend(fontsize=9, frameon=False)
    ax.grid(alpha=0.25)

    ax = axes[1]
    for name in ARCHETYPES:
        sub = cross[cross["cluster_name"] == name]
        if sub.empty:
            continue
        ax.plot(sub["Age"], sub["mean_z"], marker="o", markersize=3.5,
                linewidth=2, color=ARCHETYPE_COLORS[name], label=name)
    ax.axhline(0, color="#999999", linewidth=0.8, linestyle="--")
    ax.set_xlabel("Age")
    ax.set_ylabel("Mean era-adjusted PTS/36 (SD)")
    ax.set_title("Cross-sectional: inflated at 20 by who gets minutes",
                 fontsize=11, loc="left")
    ax.legend(fontsize=9, frameon=False)
    ax.grid(alpha=0.25)

    for ax in axes:
        ax.set_xlim(AGING_ANCHOR_AGE, 38)
    fig.suptitle("Aging curves by career archetype (1978-2017 cohort, "
                 f"{AGING_MIN_MP}+ MP seasons)", y=1.03, fontsize=12)
    fig.tight_layout()
    fig.savefig(AGING_PNG, bbox_inches="tight")
    plt.close(fig)


def write_report(peaks: pd.DataFrame, curve: pd.DataFrame,
                 cross: pd.DataFrame) -> None:
    lines = [
        "# Aging curves by archetype",
        "",
        "Generated by `make aging` from `player_era_adjusted` joined to the",
        "KMeans cohort. Do not hand-edit: regenerate and copy.",
        "",
        "## Method",
        "",
        "Two estimators are computed because they disagree for an instructive",
        "reason. The **cross-sectional** mean z-score by age is inflated at the",
        "young end: at 20-21 only exceptional players earn "
        f"{AGING_MIN_MP}+ minutes, so selection, not talent, lifts the mean.",
        "",
        "The **delta method** removes that bias. For every player with two",
        "consecutive seasons, the change in era-adjusted PTS/36 from age *a* to",
        "*a+1* is averaged by age; each player is his own control. Cumulating",
        "those deltas from age 20 gives the curve, and its maximum is the peak.",
        "",
        f"Age points need at least {AGING_MIN_PAIRS} consecutive-season pairs.",
        "",
        "## Peak and decline",
        "",
        "| Archetype | Peak age | Peak (SD) | Decline SD/year after peak | Pairs |",
        "|---|---|---|---|---|",
    ]
    for _, r in peaks.iterrows():
        slope = "—" if pd.isna(r["decline_per_year"]) else f"{r['decline_per_year']:+.3f}"
        lines.append(
            f"| {r['cluster_name']} | {r['peak_age']} | {r['peak_z']:+.3f} "
            f"| {slope} | {r['pairs']:,} |"
        )
    lines += [
        "",
        "## Curve values",
        "",
        "| Age | " + " | ".join(ARCHETYPES) + " |",
        "|---|" + "---|" * len(ARCHETYPES),
    ]
    pivot = curve.pivot(index="Age", columns="cluster_name",
                        values="cumulative_z")
    for age, row in pivot.iterrows():
        cells = ["—" if pd.isna(row.get(a)) else f"{row[a]:+.2f}"
                 for a in ARCHETYPES]
        lines.append(f"| {age} | " + " | ".join(cells) + " |")
    lines += [
        "",
        "## Cross-sectional bias, for contrast",
        "",
        "| Age | " + " | ".join(ARCHETYPES) + " |",
        "|---|" + "---|" * len(ARCHETYPES),
    ]
    pivot_cs = cross.pivot(index="Age", columns="cluster_name", values="mean_z")
    for age, row in pivot_cs.iterrows():
        cells = ["—" if pd.isna(row.get(a)) else f"{row[a]:+.2f}"
                 for a in ARCHETYPES]
        lines.append(f"| {age} | " + " | ".join(cells) + " |")
    lines += [
        "",
        "![Aging curves](figures/aging_curves.png)",
        "",
    ]
    AGING_REPORT.write_text("\n".join(lines), encoding="utf-8")


def main() -> int:
    if not DB_PATH.exists():
        print(f"database not found at {DB_PATH}; run `make db` first",
              file=sys.stderr)
        return 2
    ensure_dirs()
    matplotlib.rcParams.update(PLOT_STYLE)

    con = duckdb.connect(str(DB_PATH), read_only=True)
    try:
        seasons = load_age_seasons(con)
    finally:
        con.close()

    cross = cross_sectional(seasons)
    pairs = delta_pairs(seasons)
    delta = delta_curve(pairs)
    curve = cumulative_curve(delta)
    peaks = peak_and_decline(curve)

    plot_aging_curves(curve, cross, peaks)
    write_report(peaks, curve, cross)

    print(f"{len(seasons):,} player-seasons, {len(pairs):,} consecutive pairs")
    for _, r in peaks.iterrows():
        print(f"  {r['cluster_name']:<10} peak age {r['peak_age']} "
              f"({r['peak_z']:+.3f} SD)")
    print(f"wrote {AGING_PNG}")
    print(f"wrote {AGING_REPORT}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
