-- SAFE TO RE-RUN against populated production (live RDS).
-- This file never DROPs production tables. Schema uses CREATE TABLE IF NOT EXISTS
-- and CREATE INDEX IF NOT EXISTS; routines use CREATE OR REPLACE.
-- Greenfield wipe/recreate: bootstrap/season_goalie_table_bootstrap.sql
-- (requires SET app.allow_bootstrap = 'on' in the same session).

CREATE SCHEMA IF NOT EXISTS newapi;

-- Drop existing functions first to avoid return type conflicts
DROP FUNCTION IF EXISTS insert_season_goalies_from_staging() CASCADE;
DROP FUNCTION IF EXISTS insert_season_goalies_from_staging_with_logging() CASCADE;
DROP FUNCTION IF EXISTS get_season_goalies_occurrence_stats() CASCADE;
DROP FUNCTION IF EXISTS generate_season_goalie_data_hash(DOUBLE PRECISION, DOUBLE PRECISION, DOUBLE PRECISION, DOUBLE PRECISION, DOUBLE PRECISION, DOUBLE PRECISION, DOUBLE PRECISION, DOUBLE PRECISION, DOUBLE PRECISION, DOUBLE PRECISION, DOUBLE PRECISION, DOUBLE PRECISION, DOUBLE PRECISION, DOUBLE PRECISION, DOUBLE PRECISION) CASCADE;
DROP PROCEDURE IF EXISTS sync_season_goalies_from_staging() CASCADE;

-- Create the production season_goalie table with occurrence tracking
CREATE TABLE IF NOT EXISTS newapi.season_goalie (
    id SERIAL PRIMARY KEY,
    "playerId" BIGINT,
    "gameTypeId" BIGINT,
    "gamesPlayed" DOUBLE PRECISION,
    "goalsAgainst" DOUBLE PRECISION,
    "goalsAgainstAvg" DOUBLE PRECISION,
    "leagueAbbrev" TEXT,
    losses DOUBLE PRECISION,
    season BIGINT,
    sequence BIGINT,
    shutouts DOUBLE PRECISION,
    ties DOUBLE PRECISION,
    "timeOnIce" TEXT,
    wins DOUBLE PRECISION,
    "teamName.default" TEXT,
    assists DOUBLE PRECISION,
    "gamesStarted" DOUBLE PRECISION,
    goals DOUBLE PRECISION,
    pim DOUBLE PRECISION,
    "savePctg" DOUBLE PRECISION,
    "shotsAgainst" DOUBLE PRECISION,
    "teamCommonName.default" TEXT,
    "teamName.fr" TEXT,
    "teamPlaceNameWithPreposition.default" TEXT,
    "teamPlaceNameWithPreposition.fr" TEXT,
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
    "otLosses" DOUBLE PRECISION,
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
CREATE INDEX IF NOT EXISTS idx_season_goalie_season ON newapi.season_goalie(season);
CREATE INDEX IF NOT EXISTS idx_season_goalie_team ON newapi.season_goalie("teamName.default");
CREATE INDEX IF NOT EXISTS idx_season_goalie_league ON newapi.season_goalie("leagueAbbrev");

-- Create a table to store ETL run statistics
CREATE TABLE IF NOT EXISTS newapi.season_goalie_etl_log (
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
CREATE INDEX IF NOT EXISTS idx_season_goalie_etl_log_timestamp ON newapi.season_goalie_etl_log(run_timestamp);

-- Function to generate a hash of the important season_goalie data fields.
-- A plain SQL function so it can be inlined into the set-based upsert below.
-- Keep the output byte-for-byte the same as stored data_hash values.
CREATE OR REPLACE FUNCTION generate_season_goalie_data_hash(
    p_games_played DOUBLE PRECISION,
    p_goals_against DOUBLE PRECISION,
    p_goals_against_avg DOUBLE PRECISION,
    p_losses DOUBLE PRECISION,
    p_shutouts DOUBLE PRECISION,
    p_ties DOUBLE PRECISION,
    p_wins DOUBLE PRECISION,
    p_assists DOUBLE PRECISION,
    p_games_started DOUBLE PRECISION,
    p_goals DOUBLE PRECISION,
    p_pim DOUBLE PRECISION,
    p_save_pctg DOUBLE PRECISION,
    p_shots_against DOUBLE PRECISION,
    p_ot_losses DOUBLE PRECISION,
    p_time_on_ice TEXT
) RETURNS TEXT AS $$
    SELECT md5(
        COALESCE(p_games_played::TEXT, '') || '|' ||
        COALESCE(p_goals_against::TEXT, '') || '|' ||
        COALESCE(p_goals_against_avg::TEXT, '') || '|' ||
        COALESCE(p_losses::TEXT, '') || '|' ||
        COALESCE(p_shutouts::TEXT, '') || '|' ||
        COALESCE(p_ties::TEXT, '') || '|' ||
        COALESCE(p_wins::TEXT, '') || '|' ||
        COALESCE(p_assists::TEXT, '') || '|' ||
        COALESCE(p_games_started::TEXT, '') || '|' ||
        COALESCE(p_goals::TEXT, '') || '|' ||
        COALESCE(p_pim::TEXT, '') || '|' ||
        COALESCE(p_save_pctg::TEXT, '') || '|' ||
        COALESCE(p_shots_against::TEXT, '') || '|' ||
        COALESCE(p_ot_losses::TEXT, '') || '|' ||
        COALESCE(p_time_on_ice, '')
    )
$$ LANGUAGE sql IMMUTABLE;

-- Upsert landing or club-stats rows into newapi.season_goalie.
-- One row per key, updated in place. A NULL coming in keeps the stored value
-- instead of wiping it, so the two sources can't overwrite each other's
-- fields. Only the old rows from before this change have is_active = FALSE.
--
-- Set-based, like insert_season_skaters_from_staging_with_logging: a handful
-- of statements over the whole batch instead of several queries per staging
-- row, and only rows whose values change are written.
CREATE OR REPLACE FUNCTION insert_season_goalies_from_staging_with_logging()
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

    -- Ensure missing columns exist in staging
    ALTER TABLE staging1.season_goalie ADD COLUMN IF NOT EXISTS "teamCommonName.cs" TEXT;
    ALTER TABLE staging1.season_goalie ADD COLUMN IF NOT EXISTS "teamCommonName.de" TEXT;
    ALTER TABLE staging1.season_goalie ADD COLUMN IF NOT EXISTS "teamCommonName.es" TEXT;
    ALTER TABLE staging1.season_goalie ADD COLUMN IF NOT EXISTS "teamCommonName.fi" TEXT;
    ALTER TABLE staging1.season_goalie ADD COLUMN IF NOT EXISTS "teamCommonName.sk" TEXT;
    ALTER TABLE staging1.season_goalie ADD COLUMN IF NOT EXISTS "teamCommonName.sv" TEXT;
    ALTER TABLE staging1.season_goalie ADD COLUMN IF NOT EXISTS "teamCommonName.fr" TEXT;

    ALTER TABLE staging1.season_goalie ADD COLUMN IF NOT EXISTS "teamName.cs" TEXT;
    ALTER TABLE staging1.season_goalie ADD COLUMN IF NOT EXISTS "teamName.de" TEXT;
    ALTER TABLE staging1.season_goalie ADD COLUMN IF NOT EXISTS "teamName.fi" TEXT;
    ALTER TABLE staging1.season_goalie ADD COLUMN IF NOT EXISTS "teamName.sk" TEXT;
    ALTER TABLE staging1.season_goalie ADD COLUMN IF NOT EXISTS "teamName.sv" TEXT;

    ALTER TABLE staging1.season_goalie ADD COLUMN IF NOT EXISTS "teamPlaceNameWithPreposition.cs" TEXT;
    ALTER TABLE staging1.season_goalie ADD COLUMN IF NOT EXISTS "teamPlaceNameWithPreposition.es" TEXT;
    ALTER TABLE staging1.season_goalie ADD COLUMN IF NOT EXISTS "teamPlaceNameWithPreposition.fi" TEXT;
    ALTER TABLE staging1.season_goalie ADD COLUMN IF NOT EXISTS "teamPlaceNameWithPreposition.sk" TEXT;
    ALTER TABLE staging1.season_goalie ADD COLUMN IF NOT EXISTS "teamPlaceNameWithPreposition.sv" TEXT;
    ALTER TABLE staging1.season_goalie ADD COLUMN IF NOT EXISTS "teamPlaceNameWithPreposition.fr" TEXT;

    DROP TABLE IF EXISTS pg_temp._sg_src;

    -- 1. The batch, with keys and stats cast once. Call-up scrapes rebuild
    --    staging1.season_goalie with mixed bigint/text/float types. Keys:
    --    NULLIF+TRIM then ::double precision::bigint so '' and '2024.0' do not
    --    abort the batch; rows whose required keys are unusable are skipped.
    --    One row per key: if staging repeats a key, the last one loaded wins.
    CREATE TEMP TABLE _sg_src ON COMMIT DROP AS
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
            "gamesPlayed"::double precision AS "gamesPlayed",
            "goalsAgainst"::double precision AS "goalsAgainst",
            "goalsAgainstAvg"::double precision AS "goalsAgainstAvg",
            losses::double precision AS losses,
            shutouts::double precision AS shutouts,
            ties::double precision AS ties,
            wins::double precision AS wins,
            assists::double precision AS assists,
            "gamesStarted"::double precision AS "gamesStarted",
            goals::double precision AS goals,
            pim::double precision AS pim,
            "savePctg"::double precision AS "savePctg",
            "shotsAgainst"::double precision AS "shotsAgainst",
            "otLosses"::double precision AS "otLosses",
            "timeOnIce"::text AS "timeOnIce",
            "teamCommonName.default"::text AS "teamCommonName.default",
            "teamName.fr"::text AS "teamName.fr",
            "teamPlaceNameWithPreposition.default"::text AS "teamPlaceNameWithPreposition.default",
            "teamPlaceNameWithPreposition.fr"::text AS "teamPlaceNameWithPreposition.fr",
            "teamCommonName.cs"::text AS "teamCommonName.cs",
            "teamCommonName.de"::text AS "teamCommonName.de",
            "teamCommonName.es"::text AS "teamCommonName.es",
            "teamCommonName.fi"::text AS "teamCommonName.fi",
            "teamCommonName.sk"::text AS "teamCommonName.sk",
            "teamCommonName.sv"::text AS "teamCommonName.sv",
            "teamName.cs"::text AS "teamName.cs",
            "teamName.de"::text AS "teamName.de",
            "teamName.fi"::text AS "teamName.fi",
            "teamName.sk"::text AS "teamName.sk",
            "teamName.sv"::text AS "teamName.sv",
            "teamCommonName.fr"::text AS "teamCommonName.fr",
            "teamPlaceNameWithPreposition.cs"::text AS "teamPlaceNameWithPreposition.cs",
            "teamPlaceNameWithPreposition.es"::text AS "teamPlaceNameWithPreposition.es",
            "teamPlaceNameWithPreposition.fi"::text AS "teamPlaceNameWithPreposition.fi",
            "teamPlaceNameWithPreposition.sk"::text AS "teamPlaceNameWithPreposition.sk",
            "teamPlaceNameWithPreposition.sv"::text AS "teamPlaceNameWithPreposition.sv"
        FROM staging1.season_goalie
        WHERE NULLIF(TRIM("playerId"::text), '') IS NOT NULL
          AND NULLIF(TRIM("gameTypeId"::text), '') IS NOT NULL
          AND NULLIF(TRIM(season::text), '') IS NOT NULL
          AND NULLIF(TRIM(sequence::text), '') IS NOT NULL
    ) s
    ORDER BY "playerId", season, sequence, "teamName.default", "gameTypeId", "leagueAbbrev", src_ctid DESC;

    SELECT count(*) INTO rows_processed FROM staging1.season_goalie
    WHERE NULLIF(TRIM("playerId"::text), '') IS NOT NULL
      AND NULLIF(TRIM("gameTypeId"::text), '') IS NOT NULL
      AND NULLIF(TRIM(season::text), '') IS NOT NULL
      AND NULLIF(TRIM(sequence::text), '') IS NOT NULL;
    SELECT count(*) INTO batch_count FROM _sg_src;

    CREATE INDEX ON _sg_src ("playerId", season, sequence, "teamName.default", "gameTypeId", "leagueAbbrev");
    ANALYZE _sg_src;

    -- 2. Same team under another sequence: give that row this batch's number
    --    instead of adding a second row for the same stint, unless the batch
    --    also has the row's own sequence (see season_skater).
    WITH unmatched AS (
        SELECT s."playerId", s.season, s.sequence, s."teamName.default", s."gameTypeId", s."leagueAbbrev",
               row_number() OVER (PARTITION BY s."playerId", s.season, s."teamName.default", s."gameTypeId", s."leagueAbbrev"
                                  ORDER BY s.sequence) AS rn
        FROM _sg_src s
        WHERE NOT EXISTS (
            SELECT 1 FROM newapi.season_goalie t
            WHERE t."playerId" = s."playerId" AND t.season = s.season AND t.sequence = s.sequence
              AND t."teamName.default" = s."teamName.default" AND t."gameTypeId" = s."gameTypeId"
              AND t."leagueAbbrev" = s."leagueAbbrev" AND t.is_active = TRUE
        )
    ),
    free AS (
        SELECT t.id, t."playerId", t.season, t."teamName.default", t."gameTypeId", t."leagueAbbrev",
               row_number() OVER (PARTITION BY t."playerId", t.season, t."teamName.default", t."gameTypeId", t."leagueAbbrev"
                                  ORDER BY t.sequence) AS rn
        FROM newapi.season_goalie t
        WHERE t.is_active = TRUE
          AND EXISTS (
              SELECT 1 FROM unmatched u
              WHERE u."playerId" = t."playerId" AND u.season = t.season AND u."teamName.default" = t."teamName.default"
                AND u."gameTypeId" = t."gameTypeId" AND u."leagueAbbrev" = t."leagueAbbrev"
          )
          AND NOT EXISTS (
              SELECT 1 FROM _sg_src s
              WHERE s."playerId" = t."playerId" AND s.season = t.season AND s.sequence = t.sequence
              AND s."teamName.default" = t."teamName.default" AND s."gameTypeId" = t."gameTypeId"
              AND s."leagueAbbrev" = t."leagueAbbrev"
          )
    )
    UPDATE newapi.season_goalie t
    SET sequence = u.sequence, updated_at = CURRENT_TIMESTAMP
    FROM unmatched u
    JOIN free f
      ON f."playerId" = u."playerId" AND f.season = u.season AND f."teamName.default" = u."teamName.default"
     AND f."gameTypeId" = u."gameTypeId" AND f."leagueAbbrev" = u."leagueAbbrev" AND f.rn = u.rn
    WHERE t.id = f.id;

    -- 3. Merge into each batch row's active row: the incoming value, or the
    --    stored one when the incoming value is NULL. Only rows the merge would
    --    change are written, decided by comparing values rather than data_hash
    --    (see season_skater); data_hash is recomputed for every row written.
    UPDATE newapi.season_goalie t SET
        "gamesPlayed" = COALESCE(s."gamesPlayed", t."gamesPlayed"),
        "goalsAgainst" = COALESCE(s."goalsAgainst", t."goalsAgainst"),
        "goalsAgainstAvg" = COALESCE(s."goalsAgainstAvg", t."goalsAgainstAvg"),
        losses = COALESCE(s.losses, t.losses),
        shutouts = COALESCE(s.shutouts, t.shutouts),
        ties = COALESCE(s.ties, t.ties),
        wins = COALESCE(s.wins, t.wins),
        assists = COALESCE(s.assists, t.assists),
        "gamesStarted" = COALESCE(s."gamesStarted", t."gamesStarted"),
        goals = COALESCE(s.goals, t.goals),
        pim = COALESCE(s.pim, t.pim),
        "savePctg" = COALESCE(s."savePctg", t."savePctg"),
        "shotsAgainst" = COALESCE(s."shotsAgainst", t."shotsAgainst"),
        "otLosses" = COALESCE(s."otLosses", t."otLosses"),
        "timeOnIce" = COALESCE(NULLIF(TRIM(s."timeOnIce"), ''), t."timeOnIce"),
        "teamCommonName.default" = COALESCE(s."teamCommonName.default", t."teamCommonName.default"),
        "teamPlaceNameWithPreposition.default" = COALESCE(s."teamPlaceNameWithPreposition.default", t."teamPlaceNameWithPreposition.default"),
        data_hash = generate_season_goalie_data_hash(
            COALESCE(s."gamesPlayed", t."gamesPlayed"),
            COALESCE(s."goalsAgainst", t."goalsAgainst"),
            COALESCE(s."goalsAgainstAvg", t."goalsAgainstAvg"),
            COALESCE(s.losses, t.losses),
            COALESCE(s.shutouts, t.shutouts),
            COALESCE(s.ties, t.ties),
            COALESCE(s.wins, t.wins),
            COALESCE(s.assists, t.assists),
            COALESCE(s."gamesStarted", t."gamesStarted"),
            COALESCE(s.goals, t.goals),
            COALESCE(s.pim, t.pim),
            COALESCE(s."savePctg", t."savePctg"),
            COALESCE(s."shotsAgainst", t."shotsAgainst"),
            COALESCE(s."otLosses", t."otLosses"),
            COALESCE(NULLIF(TRIM(s."timeOnIce"), ''), t."timeOnIce")
        ),
        updated_at = CURRENT_TIMESTAMP
    FROM _sg_src s
    WHERE t."playerId" = s."playerId" AND t.season = s.season AND t.sequence = s.sequence
              AND t."teamName.default" = s."teamName.default" AND t."gameTypeId" = s."gameTypeId"
              AND t."leagueAbbrev" = s."leagueAbbrev" AND t.is_active = TRUE
      AND (
           COALESCE(s."gamesPlayed", t."gamesPlayed") IS DISTINCT FROM t."gamesPlayed"
        OR COALESCE(s."goalsAgainst", t."goalsAgainst") IS DISTINCT FROM t."goalsAgainst"
        OR COALESCE(s."goalsAgainstAvg", t."goalsAgainstAvg") IS DISTINCT FROM t."goalsAgainstAvg"
        OR COALESCE(s.losses, t.losses) IS DISTINCT FROM t.losses
        OR COALESCE(s.shutouts, t.shutouts) IS DISTINCT FROM t.shutouts
        OR COALESCE(s.ties, t.ties) IS DISTINCT FROM t.ties
        OR COALESCE(s.wins, t.wins) IS DISTINCT FROM t.wins
        OR COALESCE(s.assists, t.assists) IS DISTINCT FROM t.assists
        OR COALESCE(s."gamesStarted", t."gamesStarted") IS DISTINCT FROM t."gamesStarted"
        OR COALESCE(s.goals, t.goals) IS DISTINCT FROM t.goals
        OR COALESCE(s.pim, t.pim) IS DISTINCT FROM t.pim
        OR COALESCE(s."savePctg", t."savePctg") IS DISTINCT FROM t."savePctg"
        OR COALESCE(s."shotsAgainst", t."shotsAgainst") IS DISTINCT FROM t."shotsAgainst"
        OR COALESCE(s."otLosses", t."otLosses") IS DISTINCT FROM t."otLosses"
        OR COALESCE(NULLIF(TRIM(s."timeOnIce"), ''), t."timeOnIce") IS DISTINCT FROM t."timeOnIce"
        OR COALESCE(s."teamCommonName.default", t."teamCommonName.default") IS DISTINCT FROM t."teamCommonName.default"
        OR COALESCE(s."teamPlaceNameWithPreposition.default", t."teamPlaceNameWithPreposition.default") IS DISTINCT FROM t."teamPlaceNameWithPreposition.default"
      );

    GET DIAGNOSTICS updated_count = ROW_COUNT;

    -- 4. No active row yet: insert one, numbered after any old inactive rows
    --    for the same key.
    WITH ins AS (
        INSERT INTO newapi.season_goalie (
            "playerId", "gameTypeId", "gamesPlayed", "goalsAgainst", "goalsAgainstAvg",
            "leagueAbbrev", losses, season, sequence, shutouts, ties, "timeOnIce",
            wins, "teamName.default", assists, "gamesStarted", goals, pim, "savePctg",
            "shotsAgainst", "teamCommonName.default", "teamName.fr",
            "teamPlaceNameWithPreposition.default", "teamPlaceNameWithPreposition.fr",
            "teamCommonName.cs", "teamCommonName.de", "teamCommonName.es",
            "teamCommonName.fi", "teamCommonName.sk", "teamCommonName.sv",
            "teamName.cs", "teamName.de", "teamName.fi", "teamName.sk", "teamName.sv",
            "otLosses", "teamCommonName.fr", "teamPlaceNameWithPreposition.cs",
            "teamPlaceNameWithPreposition.es", "teamPlaceNameWithPreposition.fi",
            "teamPlaceNameWithPreposition.sk", "teamPlaceNameWithPreposition.sv",
            occurrence_number, data_hash, is_active
        )
        SELECT
            s."playerId", s."gameTypeId", s."gamesPlayed", s."goalsAgainst", s."goalsAgainstAvg", s."leagueAbbrev", s.losses, s.season, s.sequence, s.shutouts, s.ties, s."timeOnIce", s.wins, s."teamName.default", s.assists, s."gamesStarted", s.goals, s.pim, s."savePctg", s."shotsAgainst", s."teamCommonName.default", s."teamName.fr", s."teamPlaceNameWithPreposition.default", s."teamPlaceNameWithPreposition.fr", s."teamCommonName.cs", s."teamCommonName.de", s."teamCommonName.es", s."teamCommonName.fi", s."teamCommonName.sk", s."teamCommonName.sv", s."teamName.cs", s."teamName.de", s."teamName.fi", s."teamName.sk", s."teamName.sv", s."otLosses", s."teamCommonName.fr", s."teamPlaceNameWithPreposition.cs", s."teamPlaceNameWithPreposition.es", s."teamPlaceNameWithPreposition.fi", s."teamPlaceNameWithPreposition.sk", s."teamPlaceNameWithPreposition.sv",
            COALESCE((
                SELECT MAX(t.occurrence_number) FROM newapi.season_goalie t
                WHERE t."playerId" = s."playerId" AND t.season = s.season AND t.sequence = s.sequence
              AND t."teamName.default" = s."teamName.default" AND t."gameTypeId" = s."gameTypeId"
              AND t."leagueAbbrev" = s."leagueAbbrev"
            ), 0) + 1,
            generate_season_goalie_data_hash(
                s."gamesPlayed", s."goalsAgainst", s."goalsAgainstAvg", s.losses,
                s.shutouts, s.ties, s.wins, s.assists, s."gamesStarted", s.goals,
                s.pim, s."savePctg", s."shotsAgainst", s."otLosses", s."timeOnIce"
            ),
            TRUE
        FROM _sg_src s
        WHERE NOT EXISTS (
            SELECT 1 FROM newapi.season_goalie t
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

    unchanged_count := batch_count - new_count - occurrence_count - updated_count;

    DROP TABLE IF EXISTS pg_temp._sg_src;

    duration := clock_timestamp() - start_time;

    -- Log the results
    INSERT INTO newapi.season_goalie_etl_log (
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
CREATE OR REPLACE PROCEDURE sync_season_goalies_from_staging()
LANGUAGE plpgsql AS $$
DECLARE
    result_record RECORD;
BEGIN
    SELECT * FROM insert_season_goalies_from_staging_with_logging() INTO result_record;
    
    RAISE NOTICE 'Season goalies sync completed in %:', result_record.run_duration;
    RAISE NOTICE '  Total processed: %', result_record.total_processed;
    RAISE NOTICE '  New player/team combinations: %', result_record.new_records;
    RAISE NOTICE '  Unchanged records (same data): %', result_record.unchanged_records;
    RAISE NOTICE '  New occurrences (same team, different stats): %', result_record.new_occurrences;
END;
$$;

-- View to show current/latest season_goalie stats (only active records)
CREATE OR REPLACE VIEW newapi.season_goalie_current AS
SELECT * FROM newapi.season_goalie WHERE is_active = TRUE;

-- View to show season_goalies with multiple occurrences
CREATE OR REPLACE VIEW newapi.season_goalie_multiple_stints AS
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
    s.wins,
    s.losses,
    s."goalsAgainstAvg",
    s."savePctg",
    s."gamesPlayed",
    -- Show progression between occurrences
    LAG(s.wins) OVER (PARTITION BY s."playerId", s.season, s.sequence, s."teamName.default", s."gameTypeId", s."leagueAbbrev" ORDER BY s.occurrence_number) as prev_wins,
    LAG(s.losses) OVER (PARTITION BY s."playerId", s.season, s.sequence, s."teamName.default", s."gameTypeId", s."leagueAbbrev" ORDER BY s.occurrence_number) as prev_losses,
    LAG(s."goalsAgainstAvg") OVER (PARTITION BY s."playerId", s.season, s.sequence, s."teamName.default", s."gameTypeId", s."leagueAbbrev" ORDER BY s.occurrence_number) as prev_gaa,
    LAG(s."gamesPlayed") OVER (PARTITION BY s."playerId", s.season, s.sequence, s."teamName.default", s."gameTypeId", s."leagueAbbrev" ORDER BY s.occurrence_number) as prev_games
FROM newapi.season_goalie s
WHERE (s."playerId", s.season, s.sequence, s."teamName.default", s."gameTypeId", s."leagueAbbrev") IN (
    SELECT "playerId", season, sequence, "teamName.default", "gameTypeId", "leagueAbbrev"
    FROM newapi.season_goalie 
    GROUP BY "playerId", season, sequence, "teamName.default", "gameTypeId", "leagueAbbrev"
    HAVING COUNT(*) > 1
)
ORDER BY s."playerId", s.season, s.sequence, s."teamName.default", s."gameTypeId", s."leagueAbbrev", s.occurrence_number;

-- Function to show statistics about multiple occurrences
CREATE OR REPLACE FUNCTION get_season_goalies_occurrence_stats()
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
        ', Wins: ' || MIN(s.wins) || '->' || MAX(s.wins) || 
        ', GAA: ' || MIN(s."goalsAgainstAvg") || '->' || MAX(s."goalsAgainstAvg") as stat_progression
    FROM newapi.season_goalie s
    GROUP BY s."playerId", s.season, s.sequence, s."teamName.default", s."gameTypeId", s."leagueAbbrev"
    HAVING COUNT(*) > 1
    ORDER BY COUNT(*) DESC, s."playerId", s.season;
END;
$$ LANGUAGE plpgsql;

-- View to see recent ETL runs
CREATE OR REPLACE VIEW newapi.season_goalie_etl_summary AS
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
FROM newapi.season_goalie_etl_log
ORDER BY run_timestamp DESC;

-- Live RDS: this whole file is safe to re-apply. Do not run
-- bootstrap/season_goalie_table_bootstrap.sql against populated production.
-- CALL sync_season_goalies_from_staging();
-- After club-stats CALL sync_goalies_from_staging(), also:
--   CALL sync_season_goalies_from_club_stats();
-- (sync_season_from_club_stats.sql — every ETL, not a one-off backfill)
