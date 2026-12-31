"""Interactive dashboard over the era-adjusted NBA pipeline.

Run with `make dashboard` (or `streamlit run dashboard/app.py`). Every number
comes from the same DuckDB views the CLI pipeline builds, via
`src/dashboard_data.py`, so the dashboard cannot drift from `reports/`.

Four views:
  Era explorer    how the scoring environment moved, season by season
  Player explorer one career, raw vs era-adjusted, against league context
  Archetypes      the KMeans cohort, filterable, with the profile table
  Data quality    the 15 assertions `make quality` enforces
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import src.dashboard_data as dd  # noqa: E402
from src.make_plots import CLUSTER_COLORS  # noqa: E402

st.set_page_config(
    page_title="NBA era-adjusted performance",
    page_icon="🏀",
    layout="wide",
)

ACCENT = "#4C72B0"
WARM = "#B0413E"
GREEN = "#55A868"


@st.cache_resource
def get_connection():
    return dd.connect()


@st.cache_data(show_spinner=False)
def load_era_seasons() -> pd.DataFrame:
    return dd.era_seasons(get_connection())


@st.cache_data(show_spinner=False)
def load_era_decades() -> pd.DataFrame:
    return dd.era_decades(get_connection())


@st.cache_data(show_spinner=False)
def load_cohort() -> pd.DataFrame:
    return dd.cluster_cohort(get_connection())


@st.cache_data(show_spinner=False)
def load_quality() -> pd.DataFrame:
    return dd.quality_results(get_connection())


@st.cache_data(show_spinner=False)
def load_aging() -> dict[str, pd.DataFrame]:
    return dd.aging_frames(get_connection())


def _base_layout(fig: go.Figure, height: int = 380) -> go.Figure:
    fig.update_layout(
        height=height,
        margin=dict(l=10, r=10, t=40, b=10),
        plot_bgcolor="white",
        hovermode="x unified",
        legend=dict(orientation="h", yanchor="bottom", y=1.02, x=0),
    )
    fig.update_xaxes(showgrid=False)
    fig.update_yaxes(gridcolor="#eeeeee")
    return fig


# --------------------------------------------------------------------------
# Header
# --------------------------------------------------------------------------
try:
    con = get_connection()
except FileNotFoundError as exc:
    st.error(str(exc))
    st.stop()

seasons = load_era_seasons()
extremes = dd.era_extremes(con)

st.title("🏀 NBA era-adjusted performance")
st.caption(
    "24,624 player-seasons · 3,921 players · 1950–2017 · "
    "DuckDB views built by `make db`, clustered by `make clusters`"
)

c1, c2, c3, c4 = st.columns(4)
c1.metric("Seasons with league baselines", extremes["seasons"])
c2.metric(
    "Easiest scoring season",
    extremes["easiest"]["year"],
    f"index {extremes['easiest']['index']:.3f}",
)
c3.metric(
    "Hardest scoring season",
    extremes["hardest"]["year"],
    f"index {extremes['hardest']['index']:.3f}",
    delta_color="inverse",
)
c4.metric("Clustered careers", f"{len(load_cohort()):,}")

tab_era, tab_player, tab_clusters, tab_aging, tab_quality = st.tabs(
    ["Era explorer", "Player explorer", "Archetypes", "Aging", "Data quality"]
)

# --------------------------------------------------------------------------
# Era explorer
# --------------------------------------------------------------------------
with tab_era:
    left, right = st.columns([2, 1])

    with left:
        metric = st.radio(
            "Series",
            ["Raw volume vs per-minute rate", "Scoring index", "League rates"],
            horizontal=True,
            label_visibility="collapsed",
        )

        if metric == "Raw volume vs per-minute rate":
            fig = go.Figure()
            fig.add_trace(go.Scatter(
                x=seasons["Year"], y=seasons["pts_per_player"],
                name="PTS per player-season", line=dict(color=WARM, width=2),
                fill="tozeroy", fillcolor="rgba(176,65,62,0.12)",
            ))
            fig.add_trace(go.Scatter(
                x=seasons["Year"], y=seasons["lg_pts_per_36"] * 50,
                name="League PTS/36 (×50, right axis)", yaxis="y2",
                line=dict(color=ACCENT, width=2, dash="dot"),
            ))
            fig.update_layout(
                yaxis=dict(title="PTS per player-season"),
                yaxis2=dict(title="League PTS/36", overlaying="y",
                            side="right", showgrid=False),
            )
            st.plotly_chart(_base_layout(fig, 420), width="stretch")
            st.caption(
                "Raw volume collapses ~35% from the 1960s to the 2010s; the "
                "per-minute rate falls only ~16%. Most of the gap is minutes "
                "and pace, not shooting."
            )

        elif metric == "Scoring index":
            fig = go.Figure()
            fig.add_trace(go.Scatter(
                x=seasons["Year"], y=seasons["scoring_index"],
                name="Scoring index", line=dict(color=GREEN, width=2),
            ))
            fig.add_hline(y=1.0, line=dict(color="#999999", width=1, dash="dash"))
            fig.update_layout(yaxis=dict(title="Scoring index (1.0 = average)"))
            st.plotly_chart(_base_layout(fig, 420), width="stretch")
            st.caption(
                "Above 1.0 the league scored more efficiently per minute than "
                "its 1952–2017 average. Dips at 1999 and 2012 are lockouts."
            )

        else:
            fig = go.Figure()
            for col, label, color in [
                ("lg_pts_per_36", "Points / 36", ACCENT),
                ("lg_ast_per_36", "Assists / 36", GREEN),
                ("lg_trb_per_36", "Rebounds / 36", "#DD8452"),
            ]:
                fig.add_trace(go.Scatter(
                    x=seasons["Year"], y=seasons[col], name=label,
                    line=dict(color=color, width=2),
                ))
            fig.update_layout(yaxis=dict(title="Per 36 minutes"))
            st.plotly_chart(_base_layout(fig, 420), width="stretch")

    with right:
        decades = load_era_decades()
        fig = px.bar(
            decades, x=decades["decade"].astype(str) + "s", y="scoring_index",
            color="scoring_index", color_continuous_scale=["#B0413E", "#f0f0f0", "#4C72B0"],
            range_color=(0.85, 1.15),
        )
        fig.add_hline(y=1.0, line=dict(color="#333333", width=1))
        fig.update_layout(
            coloraxis_showscale=False,
            yaxis=dict(title="Mean scoring index", range=(0.75, 1.2)),
            xaxis=dict(title=""),
            height=420, margin=dict(l=10, r=10, t=40, b=10),
            plot_bgcolor="white",
        )
        fig.update_xaxes(showgrid=False)
        fig.update_yaxes(gridcolor="#eeeeee")
        st.plotly_chart(fig, width="stretch")
        st.caption("Decade averages. Red = harder to score than average.")

    st.divider()
    st.subheader("Season leaders")
    lc1, lc2, lc3 = st.columns([1, 1.4, 1])
    year = lc1.selectbox("Season", sorted(seasons["Year"].unique(), reverse=True))
    rate = lc2.selectbox(
        "Rank by", list(dd.RATE_CHOICES), format_func=dd.RATE_CHOICES.get
    )
    limit = lc3.slider("Rows", 5, 30, 12)
    leaders = dd.season_leaders(con, int(year), rate, limit)
    st.dataframe(
        leaders,
        width="stretch",
        hide_index=True,
        column_config={
            "true_shooting": st.column_config.NumberColumn("TS%", format="%.3f"),
        },
    )

# --------------------------------------------------------------------------
# Player explorer
# --------------------------------------------------------------------------
with tab_player:
    cohort = load_cohort()
    query = st.text_input(
        "Search a player", value="Michael Jordan",
        help="Substring match on the 1,387 clustered careers. HOF names carry a "
             "trailing asterisk in the source data.",
    )
    matches = dd.search_players(con, query)
    if matches.empty:
        st.info("No clustered career matches that search.")
    else:
        names = matches["Player"].tolist()
        default = 0
        player = st.selectbox("Career", names, index=default)
        row = matches[matches["Player"] == player].iloc[0]
        label = cohort.loc[cohort["Player"] == player, "cluster_name"]
        archetype = label.iloc[0] if len(label) else "—"

        m1, m2, m3, m4, m5 = st.columns(5)
        m1.metric("Archetype", archetype)
        m2.metric("Seasons", int(row["seasons"]))
        m3.metric("Career MP", f"{int(row['career_mp']):,}")
        m4.metric("PTS / 100 poss", f"{row['pts_per_100_poss']:.1f}")
        m5.metric("Career TS%", f"{row['career_ts']:.3f}")

        hist = dd.player_seasons(con, player)
        left, right = st.columns(2)

        with left:
            fig = go.Figure()
            fig.add_trace(go.Scatter(
                x=hist["Year"], y=hist["pts_per_36"], name="PTS / 36",
                line=dict(color=WARM, width=2), mode="lines+markers",
            ))
            league = seasons.set_index("Year")["lg_pts_per_36"]
            fig.add_trace(go.Scatter(
                x=hist["Year"], y=league.reindex(hist["Year"]).values,
                name="League PTS / 36", line=dict(color="#999999", width=1.5, dash="dash"),
            ))
            fig.update_layout(
                title="Raw scoring rate vs league", yaxis=dict(title="PTS / 36 min"),
            )
            st.plotly_chart(_base_layout(fig, 360), width="stretch")

        with right:
            fig = go.Figure()
            fig.add_trace(go.Scatter(
                x=hist["Year"], y=hist["pts_36_z"], name="PTS/36 z-score",
                line=dict(color=ACCENT, width=2), mode="lines+markers",
            ))
            fig.add_hline(y=0, line=dict(color="#999999", width=1, dash="dash"))
            fig.update_layout(
                title="Era-adjusted: SDs above that season's league mean",
                yaxis=dict(title="z-score"),
            )
            st.plotly_chart(_base_layout(fig, 360), width="stretch")

        st.caption(
            "The left panel mixes eras; the right panel removes each season's "
            "league mean and SD, so a 1962 season and a 2013 season are on the "
            "same scale."
        )
        with st.expander("Season table"):
            st.dataframe(hist, width="stretch", hide_index=True)

# --------------------------------------------------------------------------
# Archetypes
# --------------------------------------------------------------------------
with tab_clusters:
    cohort = load_cohort()
    summary = dd.cluster_summary(cohort)

    left, right = st.columns([1.6, 1])
    with left:
        xcol = st.selectbox(
            "X axis", dd.FEATURES, index=0,
            format_func=lambda c: c.replace("_", " "),
        )
        ycol = st.selectbox(
            "Y axis", dd.FEATURES, index=1,
            format_func=lambda c: c.replace("_", " "),
        )
        picked = st.multiselect(
            "Archetypes", sorted(cohort["cluster_name"].unique()),
            default=sorted(cohort["cluster_name"].unique()),
        )
        sub = cohort[cohort["cluster_name"].isin(picked)]
        fig = px.scatter(
            sub, x=xcol, y=ycol, color="cluster_name",
            color_discrete_sequence=CLUSTER_COLORS,
            hover_data=["Player", "seasons", "career_mp"],
            opacity=0.55,
        )
        fig.update_traces(marker=dict(size=6, line=dict(width=0)))
        cent = sub.groupby("cluster_name")[[xcol, ycol]].mean().reset_index()
        fig.add_trace(go.Scatter(
            x=cent[xcol], y=cent[ycol], mode="markers+text",
            marker=dict(symbol="x", size=14, color="#111111",
                        line=dict(color="white", width=1)),
            text=cent["cluster_name"], textposition="top center",
            textfont=dict(size=10, color="#111111"),
            name="centroid", hoverinfo="skip",
        ))
        fig.update_layout(
            xaxis=dict(title=xcol.replace("_", " ")),
            yaxis=dict(title=ycol.replace("_", " ")),
            legend=dict(orientation="h", yanchor="bottom", y=1.02, x=0),
        )
        st.plotly_chart(_base_layout(fig, 520), width="stretch")

    with right:
        st.subheader("Cluster profiles")
        st.dataframe(
            summary.drop(columns=["cluster"]),
            width="stretch", hide_index=True,
        )
        st.caption(
            "k=3 chosen by silhouette over k=3..7; assignments identical across "
            "5 seeds. Rates are per 100 possessions, 1978–2017."
        )

    st.divider()
    st.subheader("Members")
    pick = st.selectbox("Archetype", summary["cluster_name"].tolist())
    st.dataframe(
        dd.cluster_members(cohort, pick),
        width="stretch", hide_index=True, height=340,
    )

# --------------------------------------------------------------------------
# Aging
# --------------------------------------------------------------------------
with tab_aging:
    aging = load_aging()
    curve, cross, peaks = aging["curve"], aging["cross"], aging["peaks"]

    st.caption(
        "Delta method: each player's own year-over-year change in era-adjusted "
        "PTS/36, averaged by age and cumulated from 20. The cross-sectional "
        "mean is shown beside it because it is inflated at 20-21 by selection — "
        "only exceptional players earn minutes that young."
    )

    left, right = st.columns(2)
    with left:
        fig = go.Figure()
        for name in sorted(curve["cluster_name"].unique()):
            sub = curve[curve["cluster_name"] == name].sort_values("Age")
            fig.add_trace(go.Scatter(
                x=sub["Age"], y=sub["cumulative_z"], name=name,
                mode="lines+markers", line=dict(width=2),
            ))
            peak = peaks[peaks["cluster_name"] == name]
            if not peak.empty:
                fig.add_trace(go.Scatter(
                    x=[peak["peak_age"].iloc[0]], y=[peak["peak_z"].iloc[0]],
                    mode="markers", marker=dict(symbol="star", size=15,
                                                line=dict(color="white", width=1)),
                    name=f"{name} peak", showlegend=False, hoverinfo="skip",
                ))
        fig.add_hline(y=0, line=dict(color="#999999", width=1, dash="dash"))
        fig.update_layout(
            title="Delta method: within-player change",
            xaxis=dict(title="Age"),
            yaxis=dict(title="Cumulative PTS/36 (SD, anchored at 20)"),
        )
        st.plotly_chart(_base_layout(fig, 420), width="stretch")

    with right:
        fig = go.Figure()
        for name in sorted(cross["cluster_name"].unique()):
            sub = cross[cross["cluster_name"] == name].sort_values("Age")
            fig.add_trace(go.Scatter(
                x=sub["Age"], y=sub["mean_z"], name=name,
                mode="lines+markers", line=dict(width=2, dash="dot"),
            ))
        fig.add_hline(y=0, line=dict(color="#999999", width=1, dash="dash"))
        fig.update_layout(
            title="Cross-sectional: inflated at the young end",
            xaxis=dict(title="Age"),
            yaxis=dict(title="Mean PTS/36 (SD)"),
        )
        st.plotly_chart(_base_layout(fig, 420), width="stretch")

    st.subheader("Peak and decline")
    st.dataframe(
        peaks[["cluster_name", "peak_age", "peak_z", "decline_per_year", "pairs"]],
        width="stretch", hide_index=True,
        column_config={
            "cluster_name": "Archetype",
            "peak_age": st.column_config.NumberColumn("Peak age", format="%d"),
            "peak_z": st.column_config.NumberColumn("Peak (SD)", format="%+.3f"),
            "decline_per_year": st.column_config.NumberColumn(
                "Decline SD/year", format="%+.3f"),
            "pairs": st.column_config.NumberColumn("Pairs", format="%d"),
        },
    )
    st.caption(
        "Rebounders peak earliest and flattest — rebounding is the least "
        "skill-dependent box-score skill. Scorers reach the highest level and "
        "fall fastest."
    )

# --------------------------------------------------------------------------
# Data quality
# --------------------------------------------------------------------------
with tab_quality:
    quality = load_quality()
    errors = quality[quality["severity"] == "error"]
    warnings = quality[quality["severity"] == "warning"]
    failed = int((~quality["passed"]).sum())

    q1, q2, q3 = st.columns(3)
    q1.metric("Assertions", len(quality))
    q2.metric("Hard errors", len(errors))
    q3.metric("Pinned warnings", len(warnings))

    if failed == 0:
        st.success("All 15 assertions pass — the published numbers are guarded.")
    else:
        st.warning(f"{failed} assertion(s) not ok.")

    st.dataframe(
        quality[["name", "description", "severity", "passed", "observed", "expected"]],
        width="stretch", hide_index=True,
    )
    st.caption(
        "Warnings are documented source-data defects (a player-name collision, "
        "TOT inconsistencies) pinned to exact counts, so drift fails the build."
    )

st.divider()
st.caption(
    "Built with DuckDB · pandas · scikit-learn · Plotly · Streamlit. "
    "Pipeline: `make all`. Figures: `make plots`."
)
