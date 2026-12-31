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

PLOT_STYLE = {"figure.dpi": 150, "axes.spines.top": False,
              "axes.spines.right": False, "font.size": 10}

# Cluster identity colours, reused across both scatters so a reader can
# follow a cluster between the two projections. Muted, print-safe palette.
CLUSTER_COLORS = ["#4C72B0", "#DD8452", "#55A868", "#C44E52", "#8172B3",
                  "#937860", "#DA8BC3"]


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
    fig, axes = plt.subplots(3, 1, figsize=(8, 9.5), sharex=True)
    s = season

    ax = axes[0]
    ax.plot(s["Year"], s["pts_per_player"], color="#B0413E", lw=1.6)
    ax.fill_between(s["Year"], 0, s["pts_per_player"], color="#B0413E",
                    alpha=0.12)
    peak = s.loc[s["pts_per_player"].idxmax()]
    ax.annotate(f"peak {int(peak['pts_per_player']):,.0f} ({int(peak['Year'])})",
                (peak["Year"], peak["pts_per_player"]), xytext=(0, 12),
                textcoords="offset points", ha="center", fontsize=9)
    ax.set_ylim(0, s["pts_per_player"].max() * 1.25)
    ax.set_ylabel("PTS per player-season")
    ax.set_title("Raw volume: peaks ~800, ends ~520 — looks like a collapse",
                 fontsize=11, loc="left")

    ax = axes[1]
    ax.plot(s["Year"], s["lg_pts_per_36"], color="#4C72B0", lw=1.6)
    ax.fill_between(s["Year"], s["lg_pts_per_36"].min() * 0.94, s["lg_pts_per_36"],
                    color="#4C72B0", alpha=0.12)
    ax.set_ylim(s["lg_pts_per_36"].min() * 0.94,
                s["lg_pts_per_36"].max() * 1.06)
    ax.annotate(f"1967: {s.loc[s['Year'] == 1967, 'lg_pts_per_36'].iloc[0]:.1f}",
                (1967, s.loc[s["Year"] == 1967, "lg_pts_per_36"].iloc[0]),
                xytext=(-30, 10), textcoords="offset points", fontsize=9)
    ax.set_ylabel("League PTS / 36 MP")
    ax.set_title("Per-minute rate: only ~16.6 → ~14 PTS/36 across the same span",
                 fontsize=11, loc="left")

    ax = axes[2]
    ax.plot(s["Year"], s["scoring_index"], color="#55A868", lw=1.6)
    ax.axhline(1.0, color="#999999", linewidth=0.8, linestyle="--")
    ax.fill_between(s["Year"], s["scoring_index"], 1.0,
                    where=s["scoring_index"] >= 1.0, color="#55A868",
                    alpha=0.18)
    ax.fill_between(s["Year"], s["scoring_index"], 1.0,
                    where=s["scoring_index"] < 1.0, color="#B0413E",
                    alpha=0.18)
    lo = s.loc[s["scoring_index"].idxmin()]
    hi = s.loc[s["scoring_index"].idxmax()]
    ax.annotate(f"hardest {int(lo['Year'])} ({lo['scoring_index']:.2f})",
                (lo["Year"], lo["scoring_index"]), xytext=(10, -14),
                textcoords="offset points", fontsize=9)
    ax.annotate(f"easiest {int(hi['Year'])} ({hi['scoring_index']:.2f})",
                (hi["Year"], hi["scoring_index"]), xytext=(-40, 8),
                textcoords="offset points", fontsize=9)
    ax.set_ylim(0.75, 1.20)
    ax.set_ylabel("Scoring index")
    ax.set_xlabel("Season")
    ax.set_title("Era index (1.0 = 1952-2017 average league PTS/36)",
                 fontsize=11, loc="left")

    for ax in axes:
        ax.set_xlim(s["Year"].min(), s["Year"].max())
        ax.grid(alpha=0.25)
    fig.suptitle("Why era adjustment matters\n"
                 "(dips at 1999 and 2012 are lockout-shortened seasons)",
                 y=0.995, fontsize=12)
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
                      picks: list[str], offsets: dict[str, tuple]) -> None:
    sub = cohort[cohort["Player"].isin(picks)]
    ax.scatter(sub[xcol], sub[ycol], facecolors="none", edgecolors="#222222",
               s=70, linewidths=1.2, zorder=3)
    for _i, r in sub.iterrows():
        dx, dy = offsets.get(r["Player"], (6, 6))[:2]
        ha = offsets.get(r["Player"], (0, 0, "left"))[2] if len(
            offsets.get(r["Player"], ())) > 2 else "left"
        label = r["Player"].rstrip("*")
        ax.annotate(label, (r[xcol], r[ycol]), xytext=(dx, dy),
                    textcoords="offset points", ha=ha, fontsize=8, zorder=6)


def plot_cluster_scatter(cohort: pd.DataFrame, xcol: str, ycol: str,
                         path, title: str, picks: list[str],
                         offsets: dict[str, tuple[int, int]],
                         equal_aspect: bool = False,
                         legend_loc: str = "lower right") -> None:
    from matplotlib.lines import Line2D

    fig, ax = plt.subplots(figsize=(7.8, 6.2))
    cluster_ids = sorted(cohort["cluster"].unique())
    handles = []
    for cid in cluster_ids:
        sub = cohort[cohort["cluster"] == cid]
        color = CLUSTER_COLORS[cid % len(CLUSTER_COLORS)]
        ax.scatter(sub[xcol], sub[ycol], s=14, alpha=0.5, color=color,
                   edgecolors="none")
        handles.append(Line2D([], [], marker="o", linestyle="none",
                              color=color, markersize=7, alpha=0.8,
                              label=f"{sub['cluster_name'].iloc[0]} (n={len(sub)})"))
    ax.axhline(cohort[ycol].median(), color="#bbbbbb", lw=0.8, ls=":", zorder=0)
    ax.axvline(cohort[xcol].median(), color="#bbbbbb", lw=0.8, ls=":", zorder=0)
    cent = cohort.groupby("cluster")[[xcol, ycol]].mean()
    ax.scatter(cent[xcol], cent[ycol], marker="X", s=140, c="#111111",
               edgecolors="white", linewidths=1.2, zorder=4)
    for cid, row in cent.iterrows():
        ax.annotate(cohort.loc[cohort["cluster"] == cid, "cluster_name"].iloc[0],
                    (row[xcol], row[ycol]), xytext=(0, 12),
                    textcoords="offset points", ha="center",
                    fontsize=9, fontweight="bold", color="#111111", zorder=5)
    _annotate_players(ax, cohort, xcol, ycol, picks, offsets)
    handles.append(Line2D([], [], marker="X", linestyle="none", color="#111111",
                          markeredgecolor="white", markersize=11,
                          label="cluster centroid"))
    handles.append(Line2D([], [], marker="o", linestyle="none",
                          markerfacecolor="none", markeredgecolor="#222222",
                          markersize=7, markeredgewidth=1.2,
                          label="landmark player"))
    ax.set_xlabel(xcol.replace("_", " "))
    ax.set_ylabel(ycol.replace("_", " "))
    ax.set_title(title, fontsize=11.5, loc="left")
    ax.legend(handles=handles, fontsize=8.5, frameon=True, framealpha=0.9,
              loc=legend_loc)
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
        {"Michael Jordan*": (8, -4, "left"), "Magic Johnson*": (8, -12, "left"),
         "Steve Nash": (-10, 10, "right"), "John Stockton*": (0, 10, "center"),
         "Allen Iverson*": (0, -16, "center"),
         "Hakeem Olajuwon*": (0, -16, "center")},
    )
    plot_cluster_scatter(
        cohort, "trb_per_100_poss", "defense_per_100_poss",
        CLUSTER_SCATTER_TRB_DEF_PNG,
        "Career rebounding vs steals+blocks, per 100 possessions",
        ["Dennis Rodman*", "Hakeem Olajuwon*", "Michael Jordan*",
         "David Robinson*", "Alvin Robertson"],
        {"Dennis Rodman*": (-10, -4, "right"),
         "Hakeem Olajuwon*": (-4, -18, "center"),
         "David Robinson*": (8, 4, "left"),
         "Michael Jordan*": (0, 12, "center"),
         "Alvin Robertson": (-8, 12, "center")},
        equal_aspect=False, legend_loc="upper left",
    )
    print(f"wrote {ERA_CURVES_PNG}")
    print(f"wrote {ERA_DECADES_PNG}")
    print(f"wrote {CLUSTER_SCATTER_PTS_AST_PNG}")
    print(f"wrote {CLUSTER_SCATTER_TRB_DEF_PNG}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
