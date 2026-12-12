-- Grain: 1 row per deduplicated event_id
-- Deduplicates retried mobile SDK events (keeping the latest ingested_at_utc),
-- validates referential integrity & metric bounds, and assigns a deterministic
-- quarantine_reason so downstream marts cleanly split valid facts vs quarantined anomalies.

with ranked_events as (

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
        ingested_at_utc,
        row_number() over (
            partition by event_id
            order by ingested_at_utc desc, attempted_at_utc desc
        ) as event_rank

    from {{ ref('stg_app_speech__practice_events') }}

),

deduplicated as (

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
        ingested_at_utc
    from ranked_events
    where event_rank = 1

),

learners as (

    select
        learner_id,
        native_language_code,
        target_language_code,
        proficiency_tier,
        signup_date
    from {{ ref('stg_app_speech__learners') }}

),

sentences as (

    select
        sentence_id,
        language_code as sentence_language_code,
        has_reference_audio,
        needs_native_check,
        length_difficulty_tier,
        has_nordic_diacritics
    from {{ ref('int_tatoeba__sentences_enriched') }}

),

validated as (

    select
        e.event_id,
        e.learner_id,
        e.sentence_id,
        e.device_os,
        e.audio_uri,
        e.audio_duration_ms,
        e.pronunciation_score,
        e.wer_or_cer,
        e.played_reference_audio,
        e.attempted_at_utc,
        e.ingested_at_utc,
        datediff('minute', e.attempted_at_utc, e.ingested_at_utc) as ingestion_delay_minutes,
        datediff('minute', e.attempted_at_utc, e.ingested_at_utc) >= 720 as is_late_arrival,

        -- Learner & sentence context (nullable when orphaned)
        l.native_language_code,
        l.target_language_code,
        l.proficiency_tier,
        s.sentence_language_code,
        s.has_reference_audio,
        s.needs_native_check,
        s.length_difficulty_tier,
        s.has_nordic_diacritics,

        -- Explicit data quality validation flags
        (s.sentence_id is not null) as has_existing_sentence,
        (l.learner_id is not null) as has_existing_learner,
        (e.audio_duration_ms is not null and e.audio_duration_ms > 0) as has_valid_duration,
        (
            e.pronunciation_score is not null
            and e.pronunciation_score >= 0.0
            and e.pronunciation_score <= 1.0
        ) as has_valid_pronunciation_score,
        (
            e.wer_or_cer is not null
            and e.wer_or_cer >= 0.0
            and e.wer_or_cer <= 1.0
        ) as has_valid_error_rate

    from deduplicated as e
    left join learners as l
        on e.learner_id = l.learner_id
    left join sentences as s
        on e.sentence_id = s.sentence_id

),

final as (

    select
        *,
        (
            has_existing_sentence
            and has_existing_learner
            and has_valid_duration
            and has_valid_pronunciation_score
            and has_valid_error_rate
        ) as is_valid_event,
        case
            when not has_existing_sentence then 'orphan_sentence_id'
            when not has_existing_learner then 'orphan_learner_id'
            when not has_valid_duration then 'invalid_audio_duration'
            when not has_valid_pronunciation_score then 'invalid_pronunciation_score'
            when not has_valid_error_rate then 'invalid_error_rate'
            else null
        end as quarantine_reason

    from validated

)

select * from final
