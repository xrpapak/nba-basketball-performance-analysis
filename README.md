# Basketball Player & Team Performance Analysis

[![CI](https://github.com/xrpapak/nba-basketball-performance-analysis/actions/workflows/ci.yml/badge.svg)](https://github.com/xrpapak/nba-basketball-performance-analysis/actions/workflows/ci.yml)

**67 seasons. 24,624 player-seasons. 3,921 players. One command to verify all of it.**

A reproducible NBA analysis pipeline on a commodity laptop: advanced SQL on a local
DuckDB warehouse, data-quality gates, era-adjusted player rates, KMeans career
archetypes, and charts generated from the code — not hand-tuned spreadsheets.

![Career archetypes](reports/figures/cluster_scatter_pts_ast.png)

*1,387 modern-era careers (1978–2017) clustered on era-free per-100-possession
rates: scorers, playmakers, rebounders — the raw scatter behind Section 6.*

## What this project is about

Counting stats lie across eras. Wilt Chamberlain's 4,029 points in 1962 is rank 1
in raw career-scoring seasons — and rank **49** once each player is compared only
against his own era. Anyone doing historical player evaluation hits this wall.
This repo builds the full machinery around one answer:

- **The warehouse** — three CSVs become a DuckDB database with layered views
  (`make db`), replacing the project's origin as a pile of BigQuery queries
  (kept in the repo for provenance).
- **The guard rails** — 15 data-quality assertions, five of them *pinned
  warnings* for real source-data defects (a player-name collision, `TOT`
  inconsistencies) so published numbers cannot silently drift.
- **The analysis** — 26 SQL statements across window functions, team scoring,
  era adjustment; then KMeans clustering with silhouette k-selection, seed
  stability checks, and named, human-readable archetypes.
- **The delivery** — a findings memo and four figures regenerated from the
  database, with the key claims pinned by tests. 85 tests total.

`make all` runs every step end to end from a clean checkout.

---

## Repository structure

```
.
├── data/
│   ├── Seasons_Stats.csv        raw player-season stats
│   ├── Players.csv              player dimension
│   ├── player_data.csv          career span and college
│   └── data_dictionary.md       every column, type and null rate
├── sql/                         runnable DuckDB queries, 6 sections
│   ├── 01_basic_exploration.sql
│   ├── 02_window_functions.sql
│   ├── 03_team_scoring.sql
│   ├── 04_advanced_analysis.sql
│   ├── 05_player_classification.sql
│   └── 06_era_adjustment.sql
├── src/
│   ├── config.py                paths and documented constants
│   ├── build_db.py              CSV -> DuckDB, with cleaning + era views
│   ├── quality_checks.py        15 data quality assertions
│   ├── run_queries.py           executes sql/ and writes CSV output
│   ├── classify_clusters.py     KMeans career clustering (Phase 2)
│   ├── make_plots.py            era curves + cluster scatters (Phase 3)
│   ├── aging_curves.py          delta-method aging curves (Phase 5)
│   └── dashboard_data.py        dashboard data layer (no Streamlit import)
├── dashboard/
│   └── app.py                   Streamlit + Plotly interactive dashboard
├── .github/workflows/ci.yml     CI: make setup && make all on every push
├── tests/                       pytest suite, 85 tests
├── reports/                     quality + cluster reports, findings memo,
│                                figures/ (PNG charts), queries/ (generated)
├── basketball_project_sql_queries.sql   original BigQuery dialect, for provenance
├── Makefile
└── requirements.txt
```

---

## Quickstart

```bash
make setup     # create .venv and install duckdb, pandas, scikit-learn, matplotlib, plotly, streamlit, pytest
make all       # build db, run queries, check quality, cluster, plot, run tests
```

Individual steps:

```bash
make db        # data/nba.duckdb from the three CSVs
make queries   # every statement in sql/ -> reports/queries/*.csv
make quality   # 15 checks -> reports/data_quality.md
make clusters  # KMeans classification -> reports/clusters.{csv,md}
make plots     # era curves + cluster scatters -> reports/figures/*.png
make aging     # aging curves by archetype -> reports/aging_curves.md
make dashboard # Streamlit + Plotly dashboard at localhost:8501
make test      # pytest
make clean     # remove the database and generated output
```

`make all` is the single command to verify the project from a clean checkout.
CI runs exactly that on every push, then fails if the pipeline changed a tracked
source file — so "reproducible" is enforced, not asserted. Regenerated artifacts
(matplotlib PNGs differ in font rasterisation across platforms) are reported
rather than treated as failures.

**Built with:** SQL (window functions, CTEs, joins) · DuckDB · Python (pandas,
NumPy, scikit-learn, matplotlib, Plotly) · Streamlit · pytest · Makefile ·
Markdown reports.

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

> **Superseded.** 98.6% of players land in "Role Player" under these fixed
> thresholds. Section 6 replaces them with data-driven KMeans clusters on
> era-adjusted career rates.

## Section 6: Era-adjusted performance and career clustering

[`sql/06_era_adjustment.sql`](sql/06_era_adjustment.sql) ·
[`src/classify_clusters.py`](src/classify_clusters.py)

Raw career totals rank players across incompatible eras. This section puts every
season on common footing before comparing players:

20. **Decade table, raw vs per-36.** The 1960s look like a 35% scoring boom in
    raw points but score only ~16% above the 2010s per 36 minutes — the gap is
    minutes and possessions.
21. **Scoring environment index.** The easiest scoring season was 1967
    (`scoring_index` 1.158); the hardest was 1954 (0.795), with the mid-2000s
    (2004: 0.887) the toughest modern era.
22. **Wilt's 4,029 points in 1962 stays rank 1 on raw PTS but falls to rank 49**
    on within-era z-scores. Both rankings are useful; neither alone is honest.
23-25. **Career rates per 100 possessions** (1978–2017 cohort), playmaker and
    archetype views.

### KMeans career clustering (`make clusters`)

1,387 players (3+ seasons, 3,000+ career MP, 1978–2017) clustered on six
era-free career rates: points, assists, rebounds, steals+blocks, turnovers per
100 possessions, and true shooting. All features standardised; k chosen by
silhouette over k=3..7.

| Result | Value |
|---|---|
| k selected | 3 (silhouette 0.281) |
| Seed stability | completeness ≥ 1.0 across 5 seeds |
| Largest cluster share | 54.1% (vs 98.6% under the old thresholds) |

| Cluster | Players | pts/100 | ast/100 | trb/100 | TS | Career MP |
|---|---|---|---|---|---|---|
| Scorer | 751 | 94.6 | 16.1 | 37.0 | 0.539 | 16,152 |
| Playmaker | 323 | 84.4 | 37.9 | 25.6 | 0.508 | 13,537 |
| Rebounder | 313 | 87.0 | 13.8 | 75.7 | 0.520 | 11,165 |

Sanity checks a basketball reader will run: Michael Jordan → Scorer, Magic
Johnson → Playmaker, Dennis Rodman → Rebounder, Steve Nash → Playmaker, and
Scorers carry the highest true shooting and longest careers. Full report:
[`reports/clusters.md`](reports/clusters.md); per-player assignments:
`reports/clusters.csv` (regenerated by `make clusters`).

**Modelling note:** player possessions use FGA + 0.44·FTA + TOV (possessions
*used*). The Oliver team formula (− ORB) is a team-level identity — a player's
offensive rebound extends a possession finished by a teammate — and produces
impossible per-100 rates when applied to individuals.

## Section 7: Figures and findings (`make plots`)

[`src/make_plots.py`](src/make_plots.py) regenerates every chart in
[`reports/figures/`](reports/figures/) straight from the database, so a figure
can never disagree with the tables above ([`tests/test_plots.py`](tests/test_plots.py)
pins the era extremes the charts claim).

**Era curves** — raw volume vs per-minute rate vs the scoring index:

![Era curves](reports/figures/era_curves.png)

**Scoring environment by decade:**

![Decades](reports/figures/era_decades.png)

**Career archetypes** — the clustering cohort on two rate projections; centroids,
cohort medians and landmark players annotated:

![Scoring vs playmaking](reports/figures/cluster_scatter_pts_ast.png)
![Rebounding vs defense](reports/figures/cluster_scatter_trb_def.png)

The narrative summary of what the data says lives in
[`reports/findings.md`](reports/findings.md).

## Section 8: Interactive dashboard (`make dashboard`)

[`dashboard/app.py`](dashboard/app.py) ·
[`src/dashboard_data.py`](src/dashboard_data.py)

A Streamlit + Plotly app over the same DuckDB views, so it cannot disagree with
the reports above. The data layer is deliberately Streamlit-free and unit-tested;
the app itself is smoke-tested headlessly with `streamlit.testing.AppTest`.

| Tab | What you can do |
|---|---|
| Era explorer | switch between raw volume, per-minute rate, scoring index and league rates; decade bars; rank any season by seven rates |
| Player explorer | search a career, compare raw PTS/36 against the league line, then the era-adjusted z-score; season table |
| Archetypes | re-project the cohort on any two of the six features, filter clusters, read the profile table and member lists |
| Aging | delta-method aging curves per archetype, cross-sectional bias beside them, peak age and decline table |
| Data quality | the 15 assertions with severity, observed vs expected, and pass state |

**Era explorer** — the same contrast as Section 7, now interactive:

![Dashboard era explorer](reports/figures/dashboard_era_explorer.png)

**Archetypes** — the cohort re-projected on any two features, with centroids:

![Dashboard archetypes](reports/figures/dashboard_archetypes.png)

**Data quality** — the 15 assertions the build enforces:

![Dashboard data quality](reports/figures/dashboard_data_quality.png)

```bash
make dashboard   # http://localhost:8501
```

---

## Section 9: Aging curves by archetype (`make aging`)

[`src/aging_curves.py`](src/aging_curves.py) · [`reports/aging_curves.md`](reports/aging_curves.md)

When does each kind of player peak, and how fast does he fall? The naive answer
is a cross-sectional mean by age, and it is wrong at the young end: at 20–21 only
exceptional players earn 200+ minutes, so selection lifts the mean, not talent.

The **delta method** removes that bias. For every player with two consecutive
seasons, the change in era-adjusted PTS/36 from age *a* to *a+1* is averaged by
age — each player is his own control. Cumulating those deltas from age 20 gives
the curve; its maximum is the peak age.

![Aging curves](reports/figures/aging_curves.png)

| Archetype | Peak age | Peak (SD) | Decline SD/year after peak | Pairs |
|---|---|---|---|---|
| Rebounder | 21 | +0.200 | −0.107 | 2,194 |
| Playmaker | 24 | +0.729 | −0.124 | 2,261 |
| Scorer | 24 | +0.887 | −0.172 | 5,960 |

Rebounders peak earliest and flattest: rebounding is the least skill-dependent
box-score skill, so it arrives with the body and leaves slowly. Scorers reach the
highest level and fall fastest (−0.172 SD/year), which is why the league's
age-30 scorer is usually a different player than its age-24 scorer.

---

## Limitations

- **Raw counting stats are not era-comparable.** Average points per player-season
  falls from 746 in the 1960s to 512 in the 2010s, a 31% drop. But points per 36
  minutes only fall from 15.68 to 13.17 (16%), and mean minutes fall from 1,438 to
  1,073 (25%). Most of the apparent scoring decline is fewer minutes and fewer
  possessions, not worse scoring. Any ranking built on raw totals inherits this
  bias. Section 6 quantifies and removes most of it.
- **The classification thresholds are arbitrary.** Hard-coded cutoffs put 98.6% of
  players in "Role Player". Section 6 replaces them with KMeans clusters; the
  old labels are kept in Section 5 for provenance.
- **Possession metrics stop at 1974/1978** because `ORB` and `TOV` are missing
  before then, so the clustering cohort covers 1978–2017 only. Pre-1978 players
  can be compared on per-36 z-scores but not clustered on per-100 rates.
- **Name-based identity is unsafe** for the one documented collision, and Hall
  of Fame names carry a trailing `*`, so exact-match joins on `Player` need to
  keep the star.

## Roadmap

- **Phase 2 — era adjustment.** Done: per-36 and per-100-possession rates,
  scoring index, within-era z-scores, KMeans career clustering with k selection,
  seed-stability checks and 17 dedicated tests.
- **Phase 3 — delivery.** Done: era curves, cluster scatter plots (`make plots`)
  and a findings memo (`reports/findings.md`).
- **Phase 4 — interactive.** Done: Streamlit + Plotly dashboard (`make dashboard`)
  with era, player, archetype, aging and data-quality views.
- **Phase 5 — aging.** Done: delta-method aging curves per archetype
  (`make aging`), with the cross-sectional bias shown beside them.

---

## Author

Christos Papakostas

## License

MIT, see [LICENSE](LICENSE).
