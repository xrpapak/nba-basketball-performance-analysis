"""Central paths and constants for the era-adjusted pipeline."""

from __future__ import annotations

from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent

DATA_DIR = PROJECT_ROOT / "data"
SQL_DIR = PROJECT_ROOT / "sql"
REPORTS_DIR = PROJECT_ROOT / "reports"
QUERY_OUTPUT_DIR = REPORTS_DIR / "queries"

SEASON_STATS_CSV = DATA_DIR / "Seasons_Stats.csv"
PLAYERS_CSV = DATA_DIR / "Players.csv"
PLAYER_DATA_CSV = DATA_DIR / "player_data.csv"

DB_PATH = DATA_DIR / "nba.duckdb"

QUALITY_REPORT = REPORTS_DIR / "data_quality.md"

# Coverage limits of the source data, verified against the CSVs.
FIRST_SEASON = 1950
LAST_SEASON = 2017
ORB_FIRST_SEASON = 1974
TOV_FIRST_SEASON = 1978
# ORB needs 1974+, TOV needs 1978+; possessions therefore start in 1978.
POSSESSION_FIRST_SEASON = TOV_FIRST_SEASON
# Minutes below which a player-season is excluded from league rate baselines.
MP_QUALIFYING = 200

# Career clustering thresholds (see src/classify_clusters.py).
CLUSTER_MIN_SEASONS = 3
CLUSTER_MIN_MP = 3000
CLUSTER_K_RANGE = (3, 7)
CLUSTER_SEED = 42
CLUSTER_STABILITY_SEEDS = (0, 7, 13, 42, 101)
CLUSTER_OUTPUT = REPORTS_DIR / "clusters.csv"
CLUSTER_REPORT = REPORTS_DIR / "clusters.md"

# Phase 3 figures (committed, referenced from README.md).
FIGURES_DIR = REPORTS_DIR / "figures"
ERA_CURVES_PNG = FIGURES_DIR / "era_curves.png"
ERA_DECADES_PNG = FIGURES_DIR / "era_decades.png"
CLUSTER_SCATTER_PTS_AST_PNG = FIGURES_DIR / "cluster_scatter_pts_ast.png"
CLUSTER_SCATTER_TRB_DEF_PNG = FIGURES_DIR / "cluster_scatter_trb_def.png"

# Aging curves (Phase 5). Age is present on 99.97% of player-seasons, so the
# curve is built from consecutive-season pairs inside the clustered cohort.
AGING_MIN_MP = 200
# Minimum consecutive-season pairs behind an age point before it is plotted.
AGING_MIN_PAIRS = 25
AGING_ANCHOR_AGE = 20
AGING_PNG = FIGURES_DIR / "aging_curves.png"
AGING_REPORT = REPORTS_DIR / "aging_curves.md"

# Documented data defects that are known and tolerated, with the exact counts
# observed in the shipped CSVs. A check that drifts from these numbers fails.
KNOWN_NAME_COLLISIONS = 1
KNOWN_TOT_INCONSISTENCIES = 4
KNOWN_TOT_WITHOUT_TEAM_ROWS = 34


def ensure_dirs() -> None:
    """Create the output directories the pipeline writes into."""
    QUERY_OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    FIGURES_DIR.mkdir(parents=True, exist_ok=True)
