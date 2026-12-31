# Findings Memo

A one-page summary of what the pipeline found. Generated numbers come from
`make all`; figures from `make plots` (`reports/figures/`). Do not hand-edit
the numbers: regenerate and copy.

## 1. Raw stats cannot be compared across eras

![Era curves](figures/era_curves.png)

- Points per player-season peak near 800 around 1969 and sit near 520 in the
  2010s (top panel; the dips in 1999 and 2012 are lockout seasons). The same
  league measured per minute falls from ~16.6 to ~14.6 PTS/36 (middle panel):
  much of the apparent decline is pace and minutes, not shooting.
- Mean qualifying MP per player drops from 1,438 (1960s) to 1,073 (2010s) —
  volume metrics mix three effects: talent, pace, and playing time.
- After removing the season mean and SD (within-era z-scores), Wilt Chamberlain's
  4,029 points in 1962 stays rank 1 on raw PTS but falls to rank 49 — still
  historic, no longer the singularity raw totals imply.

## 2. The scoring environment has a clear shape

![Decades](figures/era_decades.png)

- Easiest scoring in league history: 1966-67 (index 1.14-1.16). Toughest: 1953-54
  (0.80). The 1996-2004 half-decade is the lowest sustained stretch since 1955
  (2004: 0.887) — the post-lockup isolation era shows up in the data.
- The rule of thumb this supports: compare a player's PTS/36 against the league's
  PTS/36 that year, never against another year's raw average.

## 3. Careers cluster into three archetypes, not ninety-eight-percent "role players"

![Scoring vs playmaking](figures/cluster_scatter_pts_ast.png)

1,387 players (3+ seasons, 3,000+ career MP, 1978-2017) on six era-free career
rates per 100 possessions. KMeans on standardised features; k=3 by silhouette
(0.281, best in 3..7), identical assignments across 5 seeds.

| Cluster | n | pts/100 | ast/100 | trb/100 | TS% | career MP |
|---|---|---|---|---|---|---|
| Scorer | 751 | 94.6 | 16.1 | 37.0 | 0.539 | 16,152 |
| Playmaker | 323 | 84.4 | 37.9 | 25.6 | 0.508 | 13,537 |
| Rebounder | 313 | 87.0 | 13.8 | 75.7 | 0.520 | 11,165 |

- The old hard thresholds labelled 98.6% of these players "Role Player"; the
  largest cluster now holds 54.1%.
- Scorers are the best finishers (TS 0.539) and have the longest careers
  (16.2k MP) — efficient scoring travels.
- The scatter shows the trade-off is continuous, not three islands: Magic
  Johnson and Steve Nash sit deep in the Playmaker cloud while remaining among
  the best scorers of their cluster, and Allen Iverson sits between clouds —
  which is why hard cut-point classifiers failed here.

![Rebounding vs defense](figures/cluster_scatter_trb_def.png)

- Rebounding (trb/100) is the most separated axis: Rodman reaches ~155 while
  the Scorer cloud sits at 20-50. steals+blocks are far less separative, and
  note rebounders carry the cluster centroid defense (20.6 vs 10.6 for
  Scorers) — size proxies defense in box-score data, a known limitation.

## 4. Practical rules that came out of the data

1. Exclude `Tm='TOT'` rows from anything per-team, include in nothing twice:
   2,123 TOT rows double-count trades (they inflated a Scorer/All-Around split
   from 28/4 to 33/5 before this was fixed).
2. Player possessions = FGA + 0.44·FTA + TOV. The Oliver team formula (−ORB)
   is a team identity; per player it produced absurdities (Rodman at 204
   pts/100).
3. Possession metrics only exist from 1978 (TOV), 3P from 1980 — every
   "all-time" rate claim needs that window stated.
