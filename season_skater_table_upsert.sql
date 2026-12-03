-- SAFE TO RE-RUN against populated production (live RDS).
-- This file never DROPs production tables. Schema uses CREATE TABLE IF NOT EXISTS
-- and CREATE INDEX IF NOT EXISTS; routines use CREATE OR REPLACE.
-- Greenfield wipe/recreate: bootstrap/season_skater_table_bootstrap.sql
-- (requires SET app.allow_bootstrap = 'on' in the same session).

CREATE SCHEMA IF NOT EXISTS newapi;

-- Drop existing functions first to avoid return type conflicts
DROP FUNCTION IF EXISTS insert_season_skaters_from_staging() CASCADE;
DROP FUNCTION IF EXISTS insert_season_skaters_from_staging_with_logging() CASCADE;
DROP FUNCTION IF EXISTS get_season_skaters_occurrence_stats() CASCADE;
DROP FUNCTION IF EXISTS generate_season_skater_data_hash(DOUBLE PRECISION, DOUBLE PRECISION, DOUBLE PRECISION, DOUBLE PRECISION, DOUBLE PRECISION, DOUBLE PRECISION, DOUBLE PRECISION, DOUBLE PRECISION, DOUBLE PRECISION, DOUBLE PRECISION, DOUBLE PRECISION, DOUBLE PRECISION, DOUBLE PRECISION, DOUBLE PRECISION, DOUBLE PRECISION, DOUBLE PRECISION) CASCADE;
DROP PROCEDURE IF EXISTS sync_season_skaters_from_staging() CASCADE;

-- Create the production season_skater table with occurrence tracking
CREATE TABLE IF NOT EXISTS newapi.season_skater (
    id SERIAL PRIMARY KEY,
    "playerId" BIGINT,
    assists BIGINT,
    "gameTypeId" BIGINT,
    "gamesPlayed" BIGINT,
    goals BIGINT,
    "leagueAbbrev" TEXT,
    pim BIGINT,
    "plusMinus" BIGINT,
    points BIGINT,
    season BIGINT,
    sequence BIGINT,
    "teamName.default" TEXT,
    "faceoffWinningPctg" DOUBLE PRECISION,
    "shootingPctg" DOUBLE PRECISION,
    shots DOUBLE PRECISION,
    "powerPlayGoals" DOUBLE PRECISION,
    "shorthandedGoals" DOUBLE PRECISION,
    "gameWinningGoals" DOUBLE PRECISION,
    "teamCommonName.default" TEXT,
    "teamCommonName.cs" TEXT,
    "teamCommonName.de" TEXT,
    "teamCommonName.es" TEXT,
    "teamCommonName.fi" TEXT,
    "teamCommonName.sk" TEXT,
    "teamCommonName.sv" TEXT,
    "teamName.cs" TEXT,
    "teamName.de" TEXT,
    "teamName.fi" TEXT,
    "teamName.sk" TEXT,
    "teamName.sv" TEXT,
    "teamPlaceNameWithPreposition.default" TEXT,
    "avgToi" DOUBLE PRECISION,
    "otGoals" DOUBLE PRECISION,
    "powerPlayPoints" DOUBLE PRECISION,
    "shorthandedPoints" DOUBLE PRECISION,
    "teamName.fr" TEXT,
    "teamPlaceNameWithPreposition.fr" TEXT,
    "teamCommonName.fr" TEXT,
    "teamPlaceNameWithPreposition.cs" TEXT,
    "teamPlaceNameWithPreposition.es" TEXT,
    "teamPlaceNameWithPreposition.fi" TEXT,
    "teamPlaceNameWithPreposition.sk" TEXT,
    "teamPlaceNameWithPreposition.sv" TEXT,
    occurrence_number INTEGER DEFAULT 1,  -- 1st, 2nd, 3rd time with same combination
    data_hash TEXT,                       -- Hash of key data fields to detect actual changes
    is_active BOOLEAN DEFAULT TRUE,       -- Only one active record per player/season/team combination
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    
    -- Unique constraint to prevent exact duplicates
    -- Using all 6 key columns from the GROUP BY
    UNIQUE("playerId", season, sequence, "teamName.default", "gameTypeId", "leagueAbbrev", occurrence_number)
);

-- Create indexes for better performance.
-- No separate ("playerId"), occurrence, or is_active index: the UNIQUE key above already
-- starts with "playerId" and covers the same columns, and with in-place updates
-- there is one row per key, so it serves the active-row lookup too.
CREATE INDEX IF NOT EXISTS idx_season_skater_season ON newapi.season_skater(season);
CREATE INDEX IF NOT EXISTS idx_season_skater_team ON newapi.season_skater("teamName.default");
CREATE INDEX IF NOT EXISTS idx_season_skater_league ON newapi.season_skater("leagueAbbrev");

-- Create a table to store ETL run statistics
CREATE TABLE IF NOT EXISTS newapi.season_skater_etl_log (
    id SERIAL PRIMARY KEY,
    run_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    total_processed INTEGER,
    new_records INTEGER,
    updated_records INTEGER,
    unchanged_records INTEGER,
    new_occurrences INTEGER,
    run_duration INTERVAL,
    notes TEXT
);

-- Create index for querying recent runs
CREATE INDEX IF NOT EXISTS idx_season_skater_etl_log_timestamp ON newapi.season_skater_etl_log(run_timestamp);

-- Function to generate a hash of the important season_skater data fields.
-- A plain SQL function so it can be inlined into the set-based upsert below.
-- Keep the output byte-for-byte the same: stored data_hash values depend on it,
-- and a different hash would make the next run rewrite every row.
CREATE OR REPLACE FUNCTION generate_season_skater_data_hash(
    p_assists DOUBLE PRECISION,
    p_games_played DOUBLE PRECISION,
    p_goals DOUBLE PRECISION,
    p_pim DOUBLE PRECISION,
    p_plus_minus DOUBLE PRECISION,
    p_points DOUBLE PRECISION,
    p_shots DOUBLE PRECISION,
    p_faceoff_winning_pctg DOUBLE PRECISION,
    p_shooting_pctg DOUBLE PRECISION,
    p_power_play_goals DOUBLE PRECISION,
    p_shorthanded_goals DOUBLE PRECISION,
    p_game_winning_goals DOUBLE PRECISION,
    p_avg_toi DOUBLE PRECISION,
    p_ot_goals DOUBLE PRECISION,
    p_power_play_points DOUBLE PRECISION,
    p_shorthanded_points DOUBLE PRECISION
) RETURNS TEXT AS $$
    SELECT md5(
        COALESCE(p_assists::TEXT, '') || '|' ||
        COALESCE(p_games_played::TEXT, '') || '|' ||
        COALESCE(p_goals::TEXT, '') || '|' ||
        COALESCE(p_pim::TEXT, '') || '|' ||
        COALESCE(p_plus_minus::TEXT, '') || '|' ||
        COALESCE(p_points::TEXT, '') || '|' ||
        COALESCE(p_shots::TEXT, '') || '|' ||
        COALESCE(p_faceoff_winning_pctg::TEXT, '') || '|' ||
        COALESCE(p_shooting_pctg::TEXT, '') || '|' ||
        COALESCE(p_power_play_goals::TEXT, '') || '|' ||
        COALESCE(p_shorthanded_goals::TEXT, '') || '|' ||
        COALESCE(p_game_winning_goals::TEXT, '') || '|' ||
        COALESCE(p_avg_toi::TEXT, '') || '|' ||
        COALESCE(p_ot_goals::TEXT, '') || '|' ||
        COALESCE(p_power_play_points::TEXT, '') || '|' ||
        COALESCE(p_shorthanded_points::TEXT, '')
    )
$$ LANGUAGE sql IMMUTABLE;

-- Average TOI in whole seconds. Landing sends 'MM:SS' ("23:40"); club-stats
-- sends fractional seconds ("858.89"). Rounding makes the two agree, so they
-- don't keep overwriting each other by a fraction of a second. Anything else
-- is NULL.
CREATE OR REPLACE FUNCTION toi_seconds(p_value TEXT)
RETURNS DOUBLE PRECISION
LANGUAGE sql IMMUTABLE AS $$
    SELECT ROUND(CASE
        WHEN TRIM(p_value) ~ '^\d+(\.\d+)?$' THEN TRIM(p_value)::double precision
        WHEN TRIM(p_value) ~ '^\d+:\d{1,2}$' THEN
            split_part(TRIM(p_value), ':', 1)::double precision * 60
            + split_part(TRIM(p_value), ':', 2)::double precision
    END)
$$;

-- The TOI to store when a batch row is merged into a stored one: the stored
-- value when nothing comes in, or when the incoming one is within a second of
-- it (landing's MM:SS and club-stats' fractional seconds round a second apart).
CREATE OR REPLACE FUNCTION season_skater_merged_toi(p_incoming DOUBLE PRECISION, p_stored DOUBLE PRECISION)
RETURNS DOUBLE PRECISION
LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE
        WHEN p_incoming IS NULL THEN p_stored
        WHEN p_stored IS NOT NULL AND ABS(p_incoming - p_stored) <= 1 THEN p_stored
        ELSE p_incoming
    END
$$;

-- Upsert landing or club-stats rows into newapi.season_skater.
-- One row per key, updated in place. The two sources each leave some stats
-- out (landing: none now that TOI parses; club-stats: powerPlayPoints,
-- shorthandedPoints, sometimes plusMinus), so a NULL coming in keeps the
-- stored value instead of wiping it. Only the old rows from before this
-- change have is_active = FALSE; nothing new is deactivated.
--
-- Set-based: a handful of statements over the whole batch instead of several
-- queries per staging row. The weekly run stages every row of every career
-- (~290k), which row by row took 47s on Aurora and ran past Supabase's 2-minute
-- statement_timeout.
CREATE OR REPLACE FUNCTION insert_season_skaters_from_staging_with_logging()
RETURNS TABLE(
    total_processed INTEGER,
    new_records INTEGER,
    updated_records INTEGER,
    unchanged_records INTEGER,
    new_occurrences INTEGER,
    run_duration INTERVAL
) AS $$
DECLARE
    rows_processed INTEGER := 0;
    new_count INTEGER := 0;
    updated_count INTEGER := 0;
    unchanged_count INTEGER := 0;
    occurrence_count INTEGER := 0;
    batch_count INTEGER := 0;
    start_time TIMESTAMP;
    duration INTERVAL;
BEGIN
    start_time := clock_timestamp();

    DROP TABLE IF EXISTS pg_temp._ss_src;

    -- 1. The batch, with keys and stats cast once. Staging types from pandas
    --    can be bigint, float or text. Keys: NULLIF+TRIM then
    --    ::double precision::bigint so '' and '2024.0' do not abort the batch;
    --    rows whose required keys are unusable are skipped. One row per key:
    --    if staging repeats a key, the last one loaded wins.
    CREATE TEMP TABLE _ss_src ON COMMIT DROP AS
    SELECT DISTINCT ON ("playerId", season, sequence, "teamName.default", "gameTypeId", "leagueAbbrev")
        s.*
    FROM (
        SELECT
            ctid AS src_ctid,
            NULLIF(TRIM("playerId"::text), '')::double precision::bigint AS "playerId",
            NULLIF(TRIM("gameTypeId"::text), '')::double precision::bigint AS "gameTypeId",
            NULLIF(TRIM(season::text), '')::double precision::bigint AS season,
            NULLIF(TRIM(sequence::text), '')::double precision::bigint AS sequence,
            "teamName.default"::text AS "teamName.default",
            "leagueAbbrev"::text AS "leagueAbbrev",
            assists::double precision AS assists,
            "gamesPlayed"::double precision AS "gamesPlayed",
            goals::double precision AS goals,
            pim::double precision AS pim,
            "plusMinus"::double precision AS "plusMinus",
            points::double precision AS points,
            "faceoffWinningPctg"::double precision AS "faceoffWinningPctg",
            "shootingPctg"::double precision AS "shootingPctg",
            shots::double precision AS shots,
            "powerPlayGoals"::double precision AS "powerPlayGoals",
            "shorthandedGoals"::double precision AS "shorthandedGoals",
            "gameWinningGoals"::double precision AS "gameWinningGoals",
            toi_seconds("avgToi"::text) AS "avgToi",
            "otGoals"::double precision AS "otGoals",
            "powerPlayPoints"::double precision AS "powerPlayPoints",
            "shorthandedPoints"::double precision AS "shorthandedPoints",
            "teamCommonName.default"::text AS "teamCommonName.default",
            "teamCommonName.cs"::text AS "teamCommonName.cs",
            "teamCommonName.de"::text AS "teamCommonName.de",
            "teamCommonName.es"::text AS "teamCommonName.es",
            "teamCommonName.fi"::text AS "teamCommonName.fi",
            "teamCommonName.sk"::text AS "teamCommonName.sk",
            "teamCommonName.sv"::text AS "teamCommonName.sv",
            "teamCommonName.fr"::text AS "teamCommonName.fr",
            "teamName.cs"::text AS "teamName.cs",
            "teamName.de"::text AS "teamName.de",
            "teamName.fi"::text AS "teamName.fi",
            "teamName.sk"::text AS "teamName.sk",
            "teamName.sv"::text AS "teamName.sv",
            "teamName.fr"::text AS "teamName.fr",
            "teamPlaceNameWithPreposition.default"::text AS "teamPlaceNameWithPreposition.default",
            "teamPlaceNameWithPreposition.fr"::text AS "teamPlaceNameWithPreposition.fr",
            "teamPlaceNameWithPreposition.cs"::text AS "teamPlaceNameWithPreposition.cs",
            "teamPlaceNameWithPreposition.es"::text AS "teamPlaceNameWithPreposition.es",
            "teamPlaceNameWithPreposition.fi"::text AS "teamPlaceNameWithPreposition.fi",
            "teamPlaceNameWithPreposition.sk"::text AS "teamPlaceNameWithPreposition.sk",
            "teamPlaceNameWithPreposition.sv"::text AS "teamPlaceNameWithPreposition.sv"
        FROM staging1.season_skater
        WHERE NULLIF(TRIM("playerId"::text), '') IS NOT NULL
          AND NULLIF(TRIM("gameTypeId"::text), '') IS NOT NULL
          AND NULLIF(TRIM(season::text), '') IS NOT NULL
          AND NULLIF(TRIM(sequence::text), '') IS NOT NULL
    ) s
    ORDER BY "playerId", season, sequence, "teamName.default", "gameTypeId", "leagueAbbrev", src_ctid DESC;

    SELECT count(*) INTO rows_processed FROM staging1.season_skater
    WHERE NULLIF(TRIM("playerId"::text), '') IS NOT NULL
      AND NULLIF(TRIM("gameTypeId"::text), '') IS NOT NULL
      AND NULLIF(TRIM(season::text), '') IS NOT NULL
      AND NULLIF(TRIM(sequence::text), '') IS NOT NULL;

    CREATE INDEX ON _ss_src ("playerId", season, sequence, "teamName.default", "gameTypeId", "leagueAbbrev");
    ANALYZE _ss_src;

    -- 2. Same team under another sequence: club-stats added this stint after
    --    a trade and guessed its number before landing had it. Give that row
    --    this batch's number instead of adding a second row for the same stint,
    --    unless the batch also has the row's own sequence (a player who returned
    --    to a team has two real stints with it). Within one player/season/team,
    --    unmatched batch rows and free stored rows are paired off in sequence
    --    order.
    WITH unmatched AS (
        SELECT s.src_ctid, s."playerId", s.season, s.sequence, s."teamName.default", s."gameTypeId", s."leagueAbbrev",
               row_number() OVER (PARTITION BY s."playerId", s.season, s."teamName.default", s."gameTypeId", s."leagueAbbrev"
                                  ORDER BY s.sequence) AS rn
        FROM _ss_src s
        WHERE NOT EXISTS (
            SELECT 1 FROM newapi.season_skater t
            WHERE t."playerId" = s."playerId" AND t.season = s.season AND t.sequence = s.sequence
              AND t."teamName.default" = s."teamName.default" AND t."gameTypeId" = s."gameTypeId"
              AND t."leagueAbbrev" = s."leagueAbbrev" AND t.is_active = TRUE
        )
    ),
    free AS (
        SELECT t.id, t."playerId", t.season, t."teamName.default", t."gameTypeId", t."leagueAbbrev",
               row_number() OVER (PARTITION BY t."playerId", t.season, t."teamName.default", t."gameTypeId", t."leagueAbbrev"
                                  ORDER BY t.sequence) AS rn
        FROM newapi.season_skater t
        WHERE t.is_active = TRUE
          AND EXISTS (
              SELECT 1 FROM unmatched u
              WHERE u."playerId" = t."playerId" AND u.season = t.season AND u."teamName.default" = t."teamName.default"
                AND u."gameTypeId" = t."gameTypeId" AND u."leagueAbbrev" = t."leagueAbbrev"
          )
          AND NOT EXISTS (
              SELECT 1 FROM _ss_src s
              WHERE s."playerId" = t."playerId" AND s.season = t.season AND s.sequence = t.sequence
                AND s."teamName.default" = t."teamName.default" AND s."gameTypeId" = t."gameTypeId"
                AND s."leagueAbbrev" = t."leagueAbbrev"
          )
    )
    UPDATE newapi.season_skater t
    SET sequence = u.sequence, updated_at = CURRENT_TIMESTAMP
    FROM unmatched u
    JOIN free f
      ON f."playerId" = u."playerId" AND f.season = u.season AND f."teamName.default" = u."teamName.default"
     AND f."gameTypeId" = u."gameTypeId" AND f."leagueAbbrev" = u."leagueAbbrev" AND f.rn = u.rn
    WHERE t.id = f.id;

    -- 3. Merge into each batch row's active row: the incoming value, or the
    --    stored one when the incoming value is NULL. Landing's MM:SS and
    --    club-stats' fractional seconds can round a second apart, so a TOI
    --    within a second of the stored one keeps the stored one; otherwise the
    --    two sources rewrite the row every run.
    --    Only rows the merge would actually change are written, decided by
    --    comparing values rather than data_hash: a stored hash can be stale
    --    (rows written before a change to what is hashed), and hashing every
    --    row of a weekly batch is most of the cost of an unchanged run.
    --    data_hash is still recomputed for every row written.
    UPDATE newapi.season_skater t SET
        assists = COALESCE(s.assists::bigint, t.assists),
        "gamesPlayed" = COALESCE(s."gamesPlayed"::bigint, t."gamesPlayed"),
        goals = COALESCE(s.goals::bigint, t.goals),
        pim = COALESCE(s.pim::bigint, t.pim),
        "plusMinus" = COALESCE(s."plusMinus"::bigint, t."plusMinus"),
        points = COALESCE(s.points::bigint, t.points),
        "faceoffWinningPctg" = COALESCE(s."faceoffWinningPctg", t."faceoffWinningPctg"),
        "shootingPctg" = COALESCE(s."shootingPctg", t."shootingPctg"),
        shots = COALESCE(s.shots, t.shots),
        "powerPlayGoals" = COALESCE(s."powerPlayGoals", t."powerPlayGoals"),
        "shorthandedGoals" = COALESCE(s."shorthandedGoals", t."shorthandedGoals"),
        "gameWinningGoals" = COALESCE(s."gameWinningGoals", t."gameWinningGoals"),
        "avgToi" = season_skater_merged_toi(s."avgToi", t."avgToi"),
        "otGoals" = COALESCE(s."otGoals", t."otGoals"),
        "powerPlayPoints" = COALESCE(s."powerPlayPoints", t."powerPlayPoints"),
        "shorthandedPoints" = COALESCE(s."shorthandedPoints", t."shorthandedPoints"),
        "teamCommonName.default" = COALESCE(s."teamCommonName.default", t."teamCommonName.default"),
        "teamPlaceNameWithPreposition.default" = COALESCE(s."teamPlaceNameWithPreposition.default", t."teamPlaceNameWithPreposition.default"),
        data_hash = generate_season_skater_data_hash(
            COALESCE(s.assists, t.assists),
            COALESCE(s."gamesPlayed", t."gamesPlayed"),
            COALESCE(s.goals, t.goals),
            COALESCE(s.pim, t.pim),
            COALESCE(s."plusMinus", t."plusMinus"),
            COALESCE(s.points, t.points),
            COALESCE(s.shots, t.shots),
            COALESCE(s."faceoffWinningPctg", t."faceoffWinningPctg"),
            COALESCE(s."shootingPctg", t."shootingPctg"),
            COALESCE(s."powerPlayGoals", t."powerPlayGoals"),
            COALESCE(s."shorthandedGoals", t."shorthandedGoals"),
            COALESCE(s."gameWinningGoals", t."gameWinningGoals"),
            season_skater_merged_toi(s."avgToi", t."avgToi"),
            COALESCE(s."otGoals", t."otGoals"),
            COALESCE(s."powerPlayPoints", t."powerPlayPoints"),
            COALESCE(s."shorthandedPoints", t."shorthandedPoints")
        ),
        updated_at = CURRENT_TIMESTAMP
    FROM _ss_src s
    WHERE t."playerId" = s."playerId" AND t.season = s.season AND t.sequence = s.sequence
      AND t."teamName.default" = s."teamName.default" AND t."gameTypeId" = s."gameTypeId"
      AND t."leagueAbbrev" = s."leagueAbbrev" AND t.is_active = TRUE
      AND (
           COALESCE(s.assists::bigint, t.assists) IS DISTINCT FROM t.assists
        OR COALESCE(s."gamesPlayed"::bigint, t."gamesPlayed") IS DISTINCT FROM t."gamesPlayed"
        OR COALESCE(s.goals::bigint, t.goals) IS DISTINCT FROM t.goals
        OR COALESCE(s.pim::bigint, t.pim) IS DISTINCT FROM t.pim
        OR COALESCE(s."plusMinus"::bigint, t."plusMinus") IS DISTINCT FROM t."plusMinus"
        OR COALESCE(s.points::bigint, t.points) IS DISTINCT FROM t.points
        OR COALESCE(s."faceoffWinningPctg", t."faceoffWinningPctg") IS DISTINCT FROM t."faceoffWinningPctg"
        OR COALESCE(s."shootingPctg", t."shootingPctg") IS DISTINCT FROM t."shootingPctg"
        OR COALESCE(s.shots, t.shots) IS DISTINCT FROM t.shots
        OR COALESCE(s."powerPlayGoals", t."powerPlayGoals") IS DISTINCT FROM t."powerPlayGoals"
        OR COALESCE(s."shorthandedGoals", t."shorthandedGoals") IS DISTINCT FROM t."shorthandedGoals"
        OR COALESCE(s."gameWinningGoals", t."gameWinningGoals") IS DISTINCT FROM t."gameWinningGoals"
        OR season_skater_merged_toi(s."avgToi", t."avgToi") IS DISTINCT FROM t."avgToi"
        OR COALESCE(s."otGoals", t."otGoals") IS DISTINCT FROM t."otGoals"
        OR COALESCE(s."powerPlayPoints", t."powerPlayPoints") IS DISTINCT FROM t."powerPlayPoints"
        OR COALESCE(s."shorthandedPoints", t."shorthandedPoints") IS DISTINCT FROM t."shorthandedPoints"
        OR COALESCE(s."teamCommonName.default", t."teamCommonName.default") IS DISTINCT FROM t."teamCommonName.default"
        OR COALESCE(s."teamPlaceNameWithPreposition.default", t."teamPlaceNameWithPreposition.default") IS DISTINCT FROM t."teamPlaceNameWithPreposition.default"
      );

    GET DIAGNOSTICS updated_count = ROW_COUNT;

    -- 4. No active row yet: insert one, numbered after any old inactive rows
    --    for the same key.
    WITH ins AS (
        INSERT INTO newapi.season_skater (
            "playerId", assists, "gameTypeId", "gamesPlayed", goals, "leagueAbbrev",
            pim, "plusMinus", points, season, sequence, "teamName.default",
            "faceoffWinningPctg", "shootingPctg", shots, "powerPlayGoals",
            "shorthandedGoals", "gameWinningGoals", "teamCommonName.default",
            "teamCommonName.cs", "teamCommonName.de", "teamCommonName.es",
            "teamCommonName.fi", "teamCommonName.sk", "teamCommonName.sv",
            "teamName.cs", "teamName.de", "teamName.fi", "teamName.sk", "teamName.sv",
            "teamPlaceNameWithPreposition.default", "avgToi", "otGoals",
            "powerPlayPoints", "shorthandedPoints", "teamName.fr",
            "teamPlaceNameWithPreposition.fr", "teamCommonName.fr",
            "teamPlaceNameWithPreposition.cs", "teamPlaceNameWithPreposition.es",
            "teamPlaceNameWithPreposition.fi", "teamPlaceNameWithPreposition.sk",
            "teamPlaceNameWithPreposition.sv",
            occurrence_number, data_hash, is_active
        )
        SELECT
            s."playerId", s.assists::bigint, s."gameTypeId", s."gamesPlayed"::bigint, s.goals::bigint, s."leagueAbbrev",
            s.pim::bigint, s."plusMinus"::bigint, s.points::bigint, s.season, s.sequence, s."teamName.default",
            s."faceoffWinningPctg", s."shootingPctg", s.shots, s."powerPlayGoals",
            s."shorthandedGoals", s."gameWinningGoals", s."teamCommonName.default",
            s."teamCommonName.cs", s."teamCommonName.de", s."teamCommonName.es",
            s."teamCommonName.fi", s."teamCommonName.sk", s."teamCommonName.sv",
            s."teamName.cs", s."teamName.de", s."teamName.fi", s."teamName.sk", s."teamName.sv",
            s."teamPlaceNameWithPreposition.default", s."avgToi", s."otGoals",
            s."powerPlayPoints", s."shorthandedPoints", s."teamName.fr",
            s."teamPlaceNameWithPreposition.fr", s."teamCommonName.fr",
            s."teamPlaceNameWithPreposition.cs", s."teamPlaceNameWithPreposition.es",
            s."teamPlaceNameWithPreposition.fi", s."teamPlaceNameWithPreposition.sk",
            s."teamPlaceNameWithPreposition.sv",
            COALESCE((
                SELECT MAX(t.occurrence_number) FROM newapi.season_skater t
                WHERE t."playerId" = s."playerId" AND t.season = s.season AND t.sequence = s.sequence
                  AND t."teamName.default" = s."teamName.default" AND t."gameTypeId" = s."gameTypeId"
                  AND t."leagueAbbrev" = s."leagueAbbrev"
            ), 0) + 1,
            generate_season_skater_data_hash(
                s.assists, s."gamesPlayed", s.goals, s.pim, s."plusMinus", s.points,
                s.shots, s."faceoffWinningPctg", s."shootingPctg", s."powerPlayGoals",
                s."shorthandedGoals", s."gameWinningGoals", s."avgToi", s."otGoals",
                s."powerPlayPoints", s."shorthandedPoints"
            ),
            TRUE
        FROM _ss_src s
        WHERE NOT EXISTS (
            SELECT 1 FROM newapi.season_skater t
            WHERE t."playerId" = s."playerId" AND t.season = s.season AND t.sequence = s.sequence
              AND t."teamName.default" = s."teamName.default" AND t."gameTypeId" = s."gameTypeId"
              AND t."leagueAbbrev" = s."leagueAbbrev" AND t.is_active = TRUE
        )
        RETURNING occurrence_number
    )
    SELECT count(*) FILTER (WHERE occurrence_number = 1),
           count(*) FILTER (WHERE occurrence_number > 1)
    INTO new_count, occurrence_count
    FROM ins;

    SELECT count(*) INTO batch_count FROM _ss_src;
    unchanged_count := batch_count - new_count - occurrence_count - updated_count;

    DROP TABLE IF EXISTS pg_temp._ss_src;

    duration := clock_timestamp() - start_time;

    -- Log the results
    INSERT INTO newapi.season_skater_etl_log (
        total_processed, new_records, updated_records, unchanged_records,
        new_occurrences, run_duration
    ) VALUES (
        rows_processed, new_count, updated_count, unchanged_count,
        occurrence_count, duration
    );

    RETURN QUERY SELECT rows_processed, new_count, updated_count, unchanged_count, occurrence_count, duration;
END;
$$ LANGUAGE plpgsql;

-- Updated procedure to use the logging function
CREATE OR REPLACE PROCEDURE sync_season_skaters_from_staging()
LANGUAGE plpgsql AS $$
DECLARE
    result_record RECORD;
BEGIN
    SELECT * FROM insert_season_skaters_from_staging_with_logging() INTO result_record;
    
    RAISE NOTICE 'Season skaters sync completed in %:', result_record.run_duration;
    RAISE NOTICE '  Total processed: %', result_record.total_processed;
    RAISE NOTICE '  New player/team combinations: %', result_record.new_records;
    RAISE NOTICE '  Unchanged records (same data): %', result_record.unchanged_records;
    RAISE NOTICE '  New occurrences (same team, different stats): %', result_record.new_occurrences;
END;
$$;

-- View to show current/latest season_skater stats (only active records)
CREATE OR REPLACE VIEW newapi.season_skater_current AS
SELECT * FROM newapi.season_skater WHERE is_active = TRUE;

-- View to show season_skaters with multiple occurrences
CREATE OR REPLACE VIEW newapi.season_skater_multiple_stints AS
SELECT 
    s."playerId",
    s.season,
    s.sequence,
    s."teamName.default",
    s."gameTypeId",
    s."leagueAbbrev",
    s.occurrence_number,
    s.created_at,
    s.updated_at,
    s.goals,
    s.assists,
    s.points,
    s."gamesPlayed",
    -- Show progression between occurrences
    LAG(s.goals) OVER (PARTITION BY s."playerId", s.season, s.sequence, s."teamName.default", s."gameTypeId", s."leagueAbbrev" ORDER BY s.occurrence_number) as prev_goals,
    LAG(s.assists) OVER (PARTITION BY s."playerId", s.season, s.sequence, s."teamName.default", s."gameTypeId", s."leagueAbbrev" ORDER BY s.occurrence_number) as prev_assists,
    LAG(s.points) OVER (PARTITION BY s."playerId", s.season, s.sequence, s."teamName.default", s."gameTypeId", s."leagueAbbrev" ORDER BY s.occurrence_number) as prev_points,
    LAG(s."gamesPlayed") OVER (PARTITION BY s."playerId", s.season, s.sequence, s."teamName.default", s."gameTypeId", s."leagueAbbrev" ORDER BY s.occurrence_number) as prev_games
FROM newapi.season_skater s
WHERE (s."playerId", s.season, s.sequence, s."teamName.default", s."gameTypeId", s."leagueAbbrev") IN (
    SELECT "playerId", season, sequence, "teamName.default", "gameTypeId", "leagueAbbrev"
    FROM newapi.season_skater 
    GROUP BY "playerId", season, sequence, "teamName.default", "gameTypeId", "leagueAbbrev"
    HAVING COUNT(*) > 1
)
ORDER BY s."playerId", s.season, s.sequence, s."teamName.default", s."gameTypeId", s."leagueAbbrev", s.occurrence_number;

-- Function to show statistics about multiple occurrences
CREATE OR REPLACE FUNCTION get_season_skaters_occurrence_stats()
RETURNS TABLE(
    player_id BIGINT,
    season_val BIGINT,
    sequence_val BIGINT,
    team_name TEXT,
    game_type BIGINT,
    league TEXT,
    total_occurrences INTEGER,
    date_range TEXT,
    stat_progression TEXT
) AS $$
BEGIN
    RETURN QUERY
    SELECT 
        s."playerId",
        s.season,
        s.sequence,
        s."teamName.default",
        s."gameTypeId",
        s."leagueAbbrev",
        COUNT(*)::INTEGER as total_occurrences,
        (MIN(s.created_at)::DATE || ' to ' || MAX(s.updated_at)::DATE) as date_range,
        'Games: ' || MIN(s."gamesPlayed") || '->' || MAX(s."gamesPlayed") || 
        ', Goals: ' || MIN(s.goals) || '->' || MAX(s.goals) || 
        ', Points: ' || MIN(s.points) || '->' || MAX(s.points) as stat_progression
    FROM newapi.season_skater s
    GROUP BY s."playerId", s.season, s.sequence, s."teamName.default", s."gameTypeId", s."leagueAbbrev"
    HAVING COUNT(*) > 1
    ORDER BY COUNT(*) DESC, s."playerId", s.season;
END;
$$ LANGUAGE plpgsql;

-- View to see recent ETL runs
CREATE OR REPLACE VIEW newapi.season_skater_etl_summary AS
SELECT 
    id,
    run_timestamp,
    total_processed,
    new_records,
    unchanged_records,
    new_occurrences,
    run_duration,
    ROUND(EXTRACT(EPOCH FROM run_duration)::NUMERIC, 2) as duration_seconds,
    CASE 
        WHEN total_processed > 0 THEN ROUND((new_records + new_occurrences)::NUMERIC / total_processed * 100, 1)
        ELSE 0 
    END as change_percentage
FROM newapi.season_skater_etl_log
ORDER BY run_timestamp DESC;

-- Live RDS: this whole file is safe to re-apply. Do not run
-- bootstrap/season_skater_table_bootstrap.sql against populated production.
-- CALL sync_season_skaters_from_staging();
-- After club-stats CALL sync_skaters_from_staging(), also:
--   CALL sync_season_skaters_from_club_stats();
-- (sync_season_from_club_stats.sql — every ETL, not a one-off backfill)
