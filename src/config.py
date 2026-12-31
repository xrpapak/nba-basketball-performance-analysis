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

# Documented data defects that are known and tolerated, with the exact counts
# observed in the shipped CSVs. A check that drifts from these numbers fails.
KNOWN_NAME_COLLISIONS = 1
KNOWN_TOT_INCONSISTENCIES = 4
KNOWN_TOT_WITHOUT_TEAM_ROWS = 34


def ensure_dirs() -> None:
    """Create the output directories the pipeline writes into."""
    QUERY_OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
