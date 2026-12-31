"""Phase 3 figures: era curves and cluster scatter plots.

Two families of charts, both regenerated from the database so they can never
drift from the numbers published in README.md and reports/clusters.md:

  era curves        raw volume vs rate-vs-the-league per season 1950-2017,
                    plus the decade summary that shows why era adjustment
                    is needed (PTS/player falls 35% while PTS/36 falls 16%).
  cluster scatters  the KMeans cohort projected onto rate pairs, coloured by
                    cluster profile, with centroids and a few landmark
                    players annotated.

Output goes to reports/figures/*.png (committed, referenced from README.md).

Run with `make plots` or `python -m src.make_plots`.
"""

from __future__ import annotations

import sys

import duckdb
import matplotlib

matplotlib.use("Agg")  # no display on CI / headless machines
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

from src.config import (  # noqa: E402
    CLUSTER_SCATTER_PTS_AST_PNG,
    CLUSTER_SCATTER_TRB_DEF_PNG,
    DB_PATH,
    ERA_CURVES_PNG,
    ERA_DECADES_PNG,
    MP_QUALIFYING,
    ensure_dirs,
)

PLOT_STYLE = {"figure.dpi": 130, "axes.spines.top": False,
              "axes.spines.right": False}

# Repaint the landmark players on both scatters with the same colour per
# cluster, so a reader can follow a player between the two projections.
CLUSTER_COLORS = ["#1f77b4", "#ff7f0e", "#2ca02c", "#d62728", "#9467bd",
                  "#8c564b", "#e377c2"]


def _era_frames(con: duckdb.DuckDBPyConnection) -> tuple[pd.DataFrame, pd.DataFrame]:
    season = con.execute(
        f"""
        SELECT l.Year,
               l.lg_pts_per_36,
               s.avg_mp,
               s.pts_per_season_player,
               e.scoring_index
        FROM league_rates l
        JOIN season_era_index e USING (Year)
        JOIN (
            SELECT Year,
                   AVG(MP) AS avg_mp,
                   SUM(PTS) / COUNT(*) AS pts_per_season_player
            FROM player_rates
            WHERE MP >= {MP_QUALIFYING}
            GROUP BY Year
        ) s USING (Year)
        ORDER BY Year
        """
    ).df()
    decade = con.execute(
        """
        SELECT (Year // 10) * 10 AS decade,
               AVG(scoring_index) AS scoring_index
        FROM season_era_index
        GROUP BY decade
        ORDER BY decade
        """
    ).df()
    # Raw volume needs the full team-row season grid, not only qualifying
    # minutes: it is the "what people remember" metric we contrast with rates.
    raw = con.execute(
        """
        SELECT Year,
               SUM(PTS) / COUNT(DISTINCT Player) AS pts_per_player
        FROM season_stats_team
        WHERE PTS IS NOT NULL
        GROUP BY Year
        """
    ).df().sort_values("Year")
    return season.merge(raw, on="Year"), decade


def plot_era_curves(season: pd.DataFrame) -> None:
    fig, axes = plt.subplots(3, 1, figsize=(8, 9), sharex=True)

    ax = axes[0]
    ax.plot(season["Year"], season["pts_per_player"], color="#444444")
    ax.set_ylabel("PTS per player-season")
    ax.set_title("Raw volume falls steeply...", fontsize=11, loc="left")

    ax = axes[1]
    ax.plot(season["Year"], season["lg_pts_per_36"], color="#1f77b4")
    ax.set_ylabel("League PTS / 36 MP")
    ax.set_title("...the per-minute rate falls far less", fontsize=11, loc="left")

    ax = axes[2]
    ax.plot(season["Year"], season["scoring_index"], color="#d62728")
    ax.axhline(1.0, color="#999999", linewidth=0.8, linestyle="--")
    ax.set_ylabel("Scoring index")
    ax.set_xlabel("Season")
    ax.set_title("Era index (1.0 = 1950-2017 average league PTS/36)",
                 fontsize=11, loc="left")

    for ax in axes:
        ax.set_xlim(season["Year"].min(), season["Year"].max())
        ax.grid(alpha=0.25)
    fig.suptitle("Why era adjustment matters (league baselines from 1952)", y=0.99)
    fig.tight_layout()
    fig.savefig(ERA_CURVES_PNG)
    plt.close(fig)


def plot_era_decades(decade: pd.DataFrame) -> None:
    fig, ax = plt.subplots(figsize=(8, 4.2))
    colors = ["#d62728" if v < 0.9 else "#1f77b4" if v > 1.1 else "#888888"
              for v in decade["scoring_index"]]
    ax.bar(decade["decade"].astype(str) + "s", decade["scoring_index"],
           color=colors)
    ax.axhline(1.0, color="#333333", linewidth=0.8)
    for x, v in zip(range(len(decade)), decade["scoring_index"]):
        ax.text(x, v + 0.015, f"{v:.2f}", ha="center", fontsize=9)
    ax.set_ylabel("Mean scoring index")
    ax.set_title("Scoring environment by decade (red = tough, blue = high-scoring)",
                 fontsize=11, loc="left")
    ax.grid(alpha=0.25, axis="y")
    fig.tight_layout()
    fig.savefig(ERA_DECADES_PNG)
    plt.close(fig)


def _annotate_players(ax, cohort: pd.DataFrame, xcol: str, ycol: str,
                      picks: list[str], offsets: dict[str, tuple[int, int]]) -> None:
    sub = cohort[cohort["Player"].isin(picks)]
    ax.scatter(sub[xcol], sub[ycol], facecolors="none", edgecolors="#222222",
               s=70, linewidths=1.2, zorder=3)
    for _i, r in sub.iterrows():
        dx, dy = offsets.get(r["Player"], (6, 6))
        label = r["Player"].rstrip("*").replace("'s", "'s")
        ax.annotate(label, (r[xcol], r[ycol]), xytext=(dx, dy),
                    textcoords="offset points", fontsize=8)


def plot_cluster_scatter(cohort: pd.DataFrame, xcol: str, ycol: str,
                         path, title: str, picks: list[str],
                         offsets: dict[str, tuple[int, int]],
                         equal_aspect: bool = False) -> None:
    fig, ax = plt.subplots(figsize=(7.5, 6))
    cluster_ids = sorted(cohort["cluster"].unique())
    for cid in cluster_ids:
        sub = cohort[cohort["cluster"] == cid]
        ax.scatter(sub[xcol], sub[ycol], s=12, alpha=0.45,
                   color=CLUSTER_COLORS[cid % len(CLUSTER_COLORS)],
                   label=f"{sub['cluster_name'].iloc[0]} (n={len(sub)})")
    cent = cohort.groupby("cluster")[[xcol, ycol]].mean()
    ax.scatter(cent[xcol], cent[ycol], marker="X", s=180, c="#111111",
               edgecolors="white", linewidths=1.0, zorder=4,
               label="cluster centroid")
    _annotate_players(ax, cohort, xcol, ycol, picks, offsets)
    ax.set_xlabel(xcol.replace("_", " "))
    ax.set_ylabel(ycol.replace("_", " "))
    ax.set_title(title, fontsize=11, loc="left")
    ax.legend(markerscale=2.2, fontsize=8, frameon=False, loc="best")
    if equal_aspect:
        lim = max(cohort[xcol].max(), cohort[ycol].max()) * 1.05
        ax.plot([0, lim], [0, lim], color="#aaaaaa", linewidth=0.8,
                linestyle=":", zorder=1)
        ax.set_xlim(0, lim)
        ax.set_ylim(0, lim)
    ax.grid(alpha=0.25)
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)


def main() -> int:
    if not DB_PATH.exists():
        print(f"database not found at {DB_PATH}; run `make db` first",
              file=sys.stderr)
        return 2
    ensure_dirs()
    matplotlib.rcParams.update(PLOT_STYLE)

    con = duckdb.connect(str(DB_PATH), read_only=True)
    from src.classify_clusters import fit, load_cohort
    cohort = fit(load_cohort(con))[0]
    season, decade = _era_frames(con)
    con.close()

    plot_era_curves(season)
    plot_era_decades(decade)
    plot_cluster_scatter(
        cohort, "pts_per_100_poss", "ast_per_100_poss",
        CLUSTER_SCATTER_PTS_AST_PNG,
        "Career scoring vs playmaking, per 100 possessions (1978-2017 cohort)",
        ["Michael Jordan*", "Magic Johnson*", "Steve Nash", "John Stockton*",
         "Allen Iverson*", "Hakeem Olajuwon*"],
        {"Michael Jordan*": (8, -4), "Magic Johnson*": (8, 4),
         "Steve Nash": (8, 4), "John Stockton*": (-14, 10),
         "Allen Iverson*": (6, 8), "Hakeem Olajuwon*": (8, -10)},
    )
    plot_cluster_scatter(
        cohort, "trb_per_100_poss", "defense_per_100_poss",
        CLUSTER_SCATTER_TRB_DEF_PNG,
        "Career rebounding vs steals+blocks, per 100 possessions",
        ["Dennis Rodman*", "Hakeem Olajuwon*", "Michael Jordan*",
         "David Robinson*", "Alvin Robertson"],
        {"Dennis Rodman*": (6, -12), "Hakeem Olajuwon*": (8, 2),
         "Michael Jordan*": (8, 2), "David Robinson*": (6, 6),
         "Alvin Robertson": (-16, 10)},
        equal_aspect=False,
    )
    print(f"wrote {ERA_CURVES_PNG}")
    print(f"wrote {ERA_DECADES_PNG}")
    print(f"wrote {CLUSTER_SCATTER_PTS_AST_PNG}")
    print(f"wrote {CLUSTER_SCATTER_TRB_DEF_PNG}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
