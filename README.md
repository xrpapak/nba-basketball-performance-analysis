# Basketball Player & Team Performance Analysis

## Project Overview

This project explores historical basketball data to uncover insights about player
performance, consistency, team scoring dynamics, and player classification. The
objective is to demonstrate both advanced SQL skills and analytical thinking
through meaningful patterns and data-driven storytelling.

The dataset covers **24,624 player-seasons** across **3,921 players** from
**1950 to 2017**.

Originally a set of BigQuery queries, the project now runs end to end on a local
machine with no cloud account: DuckDB builds the database from the raw CSVs, the
queries execute against it, and a data quality suite guards every number that
gets published.

---

## Repository structure

```
.
├── data/
│   ├── Seasons_Stats.csv        raw player-season stats
│   ├── Players.csv              player dimension
│   ├── player_data.csv          career span and college
│   └── data_dictionary.md       every column, type and null rate
├── sql/                         runnable DuckDB queries, 5 sections
│   ├── 01_basic_exploration.sql
│   ├── 02_window_functions.sql
│   ├── 03_team_scoring.sql
│   ├── 04_advanced_analysis.sql
│   └── 05_player_classification.sql
├── src/
│   ├── config.py                paths and documented constants
│   ├── build_db.py              CSV -> DuckDB, with cleaning
│   ├── quality_checks.py        15 data quality assertions
│   └── run_queries.py           executes sql/ and writes CSV output
├── tests/                       pytest suite, 31 tests
├── reports/                     generated quality report and query output
├── basketball_project_sql_queries.sql   original BigQuery dialect, for provenance
├── Makefile
└── requirements.txt
```

---

## Quickstart

```bash
make setup     # create .venv and install duckdb, pandas, pytest
make all       # build the database, run the queries, check quality, run tests
```

Individual steps:

```bash
make db        # data/nba.duckdb from the three CSVs
make queries   # every statement in sql/ -> reports/queries/*.csv
make quality   # 15 checks -> reports/data_quality.md
make test      # pytest
make clean     # remove the database and generated output
```

`make all` is the single command to verify the project from a clean checkout.

---

## Dataset

| Table | Rows | Grain |
|---|---|---|
| `season_stats` | 24,624 | one player per season per team |
| `players` | 3,922 | one row per player |
| `player_data` | 4,550 | one row per player, career span |

`season_stats` carries a `Tm = 'TOT'` row for players who changed teams
mid-season, holding their season total. Aggregating raw stats without excluding
`TOT` double counts those players. The `season_stats_team` view excludes them.

Full column documentation is in [`data/data_dictionary.md`](data/data_dictionary.md).

---

## Data quality

`make quality` runs 15 assertions and writes
[`reports/data_quality.md`](reports/data_quality.md). Ten are hard errors that
must be zero; five are pinned warnings for defects that exist in the source data
and are documented rather than hidden.

| Check | Severity | Result |
|---|---|---|
| no blank rows, unique row key, season range 1950–2017 | error | pass |
| no negative stats, FG ≤ FGA, FT ≤ FTA, 3P ≤ FG, TRB = ORB + DRB | error | pass |
| every season row has a player row | error | pass |
| `(Year, Player, Tm)` uniqueness | warning | 1 collision |
| TOT equals sum of team rows | warning | 4 violations |
| TOT rows with no team rows | warning | 34 rows |
| `ORB` / `TOV` coverage start | warning | 1974 / 1978 |

**The name collision.** `(Year, Player, Tm)` is not a unique key. Two different
players named Charles Jones played for WSB in 1989, aged 31 and 27. Any grouping
by `Player` alone merges them, and that single collision is the cause of all four
TOT consistency violations.

**The coverage gap.** `ORB` is only recorded from 1974 and `TOV` from 1978, so
possession-based metrics cannot be computed before those seasons.

---

## Section 1: Basic SQL exploration

[`sql/01_basic_exploration.sql`](sql/01_basic_exploration.sql)

1. **How many unique players exist?** 3,921.
2. **Top 10 scoring seasons by average points per player.** The 1960s dominate on
   raw points. See the limitations section: most of that gap is minutes and pace,
   not scoring rate.
3. **Most frequent team appearances.** `TOT` leads, then NYK, BOS and DET.
4. **How many players played more than 10 seasons?** 620.
5. **Average age in the first season.** 24.95 years.

## Section 2: Player performance with window functions

[`sql/02_window_functions.sql`](sql/02_window_functions.sql)

6. **Rolling 3-season average of points**, to track momentum and decline.
7. **Top scorers per season**, ranked with `RANK()`.
8. **Career total points.** Kareem Abdul-Jabbar, Karl Malone and Wilt Chamberlain
   lead all-time scoring.
9. **Players who ranked top 3 in scoring multiple times.** Michael Jordan and Karl
   Malone, 11 seasons each.

## Section 3: Team-level scoring insights

[`sql/03_team_scoring.sql`](sql/03_team_scoring.sql)

10. **Highest team scoring totals in a single season.** The 1980s Denver Nuggets.
11. **Team scoring productivity by decade**, highlighting dynasties per era.
12. **Highest share of team points by one player.** Wilt Chamberlain 1962 (40.2%)
    and Michael Jordan 1987 (35.4%) carried historically heavy loads.
13. **Most balanced teams**, smallest gap between first and second scorer.

## Section 4: Advanced analytical queries

[`sql/04_advanced_analysis.sql`](sql/04_advanced_analysis.sql)

14. **Most consistent scorers**, lowest coefficient of variation over 5+ seasons.
15. **Biggest season-to-season scoring improvement.**
16. **Biggest season-to-season scoring decline.** Injury and retirement seasons
    dominate: Larry Bird 1989, Michael Jordan 1995, Kobe Bryant 2014.
17. **Best rookie scoring seasons.** Wilt Chamberlain's debut.
18. **All-time impact** as PTS + AST + TRB. Wilt Chamberlain leads.

## Section 5: Player classification

[`sql/05_player_classification.sql`](sql/05_player_classification.sql)

19. **Classify players** as Scorer, Playmaker, Rebounder, All-Arounder or Role
    Player.

| Type | Players |
|---|---|
| Role Player | 3,765 |
| All-Arounder | 28 |
| Playmaker | 11 |
| Rebounder | 10 |
| Scorer | 4 |

Only 28 All-Arounders and 4 pure Scorers emerged from 3,818 classified players.

> **Corrected.** Earlier versions of this README reported 33 All-Arounders and 5
> Scorers. That count included `Tm = 'TOT'` rows, so players who changed teams
> mid-season were counted twice. Excluding TOT gives 28 and 4. The regression is
> pinned by `tests/test_queries.py::test_classification_with_tot_would_double_count`.

---

## Limitations

- **Raw counting stats are not era-comparable.** Average points per player-season
  falls from 682 in the 1960s to 443 in the 2010s, a 35% drop. But points per 36
  minutes only fall from 15.68 to 13.17 (16%), and mean minutes fall from 1,438 to
  1,073 (25%). Most of the apparent scoring decline is fewer minutes and fewer
  possessions, not worse scoring. Any ranking built on raw totals inherits this
  bias.
- **The classification thresholds are arbitrary.** Hard-coded cutoffs put 98.6% of
  players in "Role Player", which makes the label uninformative.
- **Possession metrics stop at 1974/1978** because `ORB` and `TOV` are missing
  before then.
- **Name-based identity is unsafe** for the one documented collision.

## Roadmap

- **Phase 2 — era adjustment.** Per-36 and per-100-possession rates, season-index
  normalisation, within-era z-scores, and KMeans clustering to replace the
  hard-coded classification thresholds.
- **Phase 3 — delivery.** Era curves, cluster scatter plots, and a findings memo.

---

## Author

Christos Papakostas

## License

MIT, see [LICENSE](LICENSE).
