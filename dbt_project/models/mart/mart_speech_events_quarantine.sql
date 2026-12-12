-- Grain: 1 row per invalid, deduplicated event_id
-- Quarantine observability mart isolating corrupted audio recordings, out-of-bounds ASR scores,
-- and orphaned sentence references so BI metrics remain clean while DE teams can triage root causes.

with invalid_events as (

    select
        event_id,
        quarantine_reason,
        learner_id,
        sentence_id,
        device_os,
        audio_uri,
        audio_duration_ms,
        pronunciation_score,
        wer_or_cer,
        attempted_at_utc,
        ingested_at_utc,
        has_existing_sentence,
        has_existing_learner,
        has_valid_duration,
        has_valid_pronunciation_score,
        has_valid_error_rate

    from {{ ref('int_app_speech__events_validated') }}
    where is_valid_event = false

)

select * from invalid_events
