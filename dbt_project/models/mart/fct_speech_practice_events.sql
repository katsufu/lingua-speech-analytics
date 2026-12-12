-- Grain: 1 row per valid, deduplicated speech practice event_id
-- Incremental fact table with a configurable lookback window (default 72h) on ingested_at_utc
-- to safely capture late-arriving offline mobile events while staying idempotent via unique_key.

{{
    config(
        materialized='incremental',
        unique_key='event_id',
        on_schema_change='sync_all_columns'
    )
}}

with valid_events as (

    select
        event_id,
        learner_id,
        sentence_id,
        device_os,
        audio_uri,
        audio_duration_ms,
        pronunciation_score,
        wer_or_cer,
        played_reference_audio,
        attempted_at_utc,
        cast(attempted_at_utc as date) as attempted_date_utc,
        ingested_at_utc,
        ingestion_delay_minutes,
        is_late_arrival,
        native_language_code,
        target_language_code,
        proficiency_tier,
        sentence_language_code,
        has_reference_audio,
        length_difficulty_tier,
        has_nordic_diacritics

    from {{ ref('int_app_speech__events_validated') }}
    where is_valid_event = true

    {% if is_incremental() %}
        and ingested_at_utc >= (
            select
                coalesce(
                    {{ subtract_hours('max(ingested_at_utc)', var('speech_events_lookback_hours', 72)) }},
                    cast('1970-01-01 00:00:00' as timestamp)
                )
            from {{ this }}
        )
    {% endif %}

)

select * from valid_events
