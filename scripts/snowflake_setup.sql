-- Snowflake deployment bootstrap script (for optional Snowflake validation / production deploy).
-- Demonstrates loading the 7 local Parquet outputs into Snowflake RAW tables using
-- native Parquet schema matching, after which `dbt build --target snowflake` runs with
-- zero SQL edits (meta.external_location in sources.yml is ignored by dbt-snowflake).

-- 1. Provision warehouse, database, and schemas
CREATE WAREHOUSE IF NOT EXISTS COMPUTE_WH
    WAREHOUSE_SIZE = 'XSMALL'
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE;

CREATE DATABASE IF NOT EXISTS LINGUA_SPEECH_DB;
CREATE SCHEMA IF NOT EXISTS LINGUA_SPEECH_DB.RAW;
CREATE SCHEMA IF NOT EXISTS LINGUA_SPEECH_DB.ANALYTICS;

USE WAREHOUSE COMPUTE_WH;
USE DATABASE LINGUA_SPEECH_DB;
USE SCHEMA RAW;

-- 2. Create Parquet file format & internal stage
CREATE OR REPLACE FILE FORMAT parquet_fmt
    TYPE = 'PARQUET'
    SNAPPY_COMPRESSION = TRUE;

CREATE OR REPLACE STAGE lingua_raw_stage
    FILE_FORMAT = parquet_fmt;

-- 3. Upload local Parquet files via SnowSQL or Snow CLI:
-- PUT file://data/fixtures/raw_*.parquet @lingua_raw_stage AUTO_COMPRESS=FALSE OVERWRITE=TRUE;
-- (Or replace data/fixtures/ with data/raw/ after running `--mode full`.)

-- 4. Create Raw landing tables and load via COPY INTO with case-insensitive column matching
CREATE OR REPLACE TABLE raw_sentences (
    sentence_id BIGINT,
    lang VARCHAR,
    text VARCHAR,
    username VARCHAR,
    date_added VARCHAR,
    date_last_modified VARCHAR
);

CREATE OR REPLACE TABLE raw_links (
    sentence_id BIGINT,
    translation_id BIGINT
);

CREATE OR REPLACE TABLE raw_tags (
    sentence_id BIGINT,
    tag_name VARCHAR
);

CREATE OR REPLACE TABLE raw_sentence_audio (
    sentence_id BIGINT,
    audio_id VARCHAR,
    username VARCHAR,
    license VARCHAR,
    attribution_url VARCHAR
);

CREATE OR REPLACE TABLE raw_sentence_text_features (
    sentence_id BIGINT,
    char_count INTEGER,
    whitespace_token_count INTEGER,
    cjk_char_count INTEGER,
    latin_char_count INTEGER,
    has_nordic_diacritics BOOLEAN,
    digit_count INTEGER
);

CREATE OR REPLACE TABLE raw_learners (
    learner_id VARCHAR,
    native_lang VARCHAR,
    target_lang VARCHAR,
    proficiency_tier VARCHAR,
    signup_date VARCHAR
);

CREATE OR REPLACE TABLE raw_speech_practice_events (
    event_id VARCHAR,
    learner_id VARCHAR,
    sentence_id BIGINT,
    device_os VARCHAR,
    audio_uri VARCHAR,
    audio_duration_ms INTEGER,
    pronunciation_score DOUBLE,
    wer_or_cer DOUBLE,
    played_reference_audio BOOLEAN,
    attempted_at VARCHAR,
    ingested_at VARCHAR
);

COPY INTO raw_sentences              FROM @lingua_raw_stage/raw_sentences.parquet              MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;
COPY INTO raw_links                  FROM @lingua_raw_stage/raw_links.parquet                  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;
COPY INTO raw_tags                   FROM @lingua_raw_stage/raw_tags.parquet                   MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;
COPY INTO raw_sentence_audio         FROM @lingua_raw_stage/raw_sentence_audio.parquet         MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;
COPY INTO raw_sentence_text_features FROM @lingua_raw_stage/raw_sentence_text_features.parquet MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;
COPY INTO raw_learners               FROM @lingua_raw_stage/raw_learners.parquet               MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;
COPY INTO raw_speech_practice_events FROM @lingua_raw_stage/raw_speech_practice_events.parquet MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;
