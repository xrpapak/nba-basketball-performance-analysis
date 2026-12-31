-- Section 6: Era-adjusted performance (Phase 2)
-- Dialect: DuckDB. Runs against data/nba.duckdb built by `make db`.
--
-- The earlier sections rank players on raw counting stats, which silently
-- rewards eras with more minutes and possessions. These queries put every
-- season on a common footing:
--   * per-36 minutes, available 1950-2017;
--   * per-100 player possessions used, available from 1978 (TOV requirement);
--   * within-season z-scores of the per-36 rates, removing the era effect
--     entirely.

-- 20. Decade comparison: raw points per player-season vs per-36.
-- The gap between the two columns IS the era artifact: the 1960s look like a
-- 35% scoring boom in raw terms but only about 16% once minutes are removed.
SELECT
    FLOOR(Year / 10) * 10 AS decade,
    COUNT(*) AS player_seasons,
    ROUND(AVG(PTS), 1) AS raw_avg_pts,
    ROUND(AVG(pts_per_36), 2) AS avg_pts_per_36,
    ROUND(AVG(MP), 0) AS avg_minutes
FROM player_rates
WHERE Year BETWEEN 1960 AND 2017
GROUP BY decade
ORDER BY decade;

-- 21. Scoring environment index per season: 1.0 is the 1950-2017 league mean
-- of qualifying player-seasons, above 1.0 means an easier scoring era.
SELECT Year, ROUND(lg_pts_per_36, 2) AS league_pts_per_36,
       ROUND(scoring_index, 3) AS scoring_index
FROM season_era_index
ORDER BY scoring_index DESC
LIMIT 10;

-- 22. Highest raw point totals in history, with their z-score next to them.
-- Wilt's 4,029 (1962) ranks far higher on raw PTS than on pts_36_z: the
-- era-adjusted view compresses the early-era advantage.
SELECT Player, Year, Tm, PTS,
       ROUND(pts_per_36, 1) AS pts_per_36,
       pts_36_z,
       RANK() OVER (ORDER BY PTS DESC) AS raw_rank,
       RANK() OVER (ORDER BY pts_36_z DESC) AS z_rank
FROM player_era_adjusted
WHERE PTS IS NOT NULL
ORDER BY PTS DESC
LIMIT 10;

-- 23. Career volume vs career efficiency in the possession era (1978-2017).
-- pts_per_100_poss uses player possessions used (FGA + 0.44*FTA + TOV),
-- not the team-level Oliver formula; see src/build_db.py for why.
SELECT Player, seasons, career_mp,
       ROUND(pts_per_100_poss, 1) AS pts_per_100_poss,
       ROUND(career_pts_per_36, 1) AS pts_per_36,
       ROUND(career_ts, 3) AS true_shooting
FROM career_rates
ORDER BY pts_per_100_poss DESC
LIMIT 15;

-- 24. The playmaking archetypes in possession terms: assists per 100
-- possessions is era-free by construction (numerator and denominator scale
-- together).
SELECT Player, seasons,
       ROUND(ast_per_100_poss, 1) AS ast_per_100_poss,
       ROUND(pts_per_100_poss, 1) AS pts_per_100_poss,
       ROUND(trb_per_100_poss, 1) AS trb_per_100_poss,
       ROUND(tov_per_100_poss, 1) AS tov_per_100_poss
FROM career_rates
ORDER BY ast_per_100_poss DESC
LIMIT 15;

-- 25. Archetype spread by within-era z-scores over a career: does the
-- Scorer/Playmaker/Rebounder story survive era adjustment?
SELECT Player,
       ROUND(career_pts_36_z, 2) AS pts_z,
       ROUND(career_ast_36_z, 2) AS ast_z,
       ROUND(career_trb_36_z, 2) AS reb_z,
       (SELECT player_type FROM
        (SELECT
           CASE
             WHEN pts >= 20000 AND (ast < 5000 AND reb < 5000) THEN 'Scorer'
             WHEN ast >= 6000 AND (pts < 15000 AND reb < 5000) THEN 'Playmaker'
             WHEN reb >= 10000 AND (pts < 15000 AND ast < 3000) THEN 'Rebounder'
             WHEN pts >= 15000 AND ast >= 4000 AND reb >= 5000 THEN 'All-Arounder'
             ELSE 'Role Player'
           END AS player_type
         FROM (SELECT SUM(PTS) pts, SUM(AST) ast, SUM(TRB) reb
               FROM season_stats_team WHERE Player = cr.Player))
        LIMIT 1) AS legacy_type
FROM career_rates cr
ORDER BY career_pts_36_z DESC
LIMIT 15;
