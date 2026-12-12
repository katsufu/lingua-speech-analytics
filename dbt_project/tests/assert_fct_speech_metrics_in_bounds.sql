-- Singular test: Domain metric bounds check on clean speech practice fact table.
-- Fails if any corrupted audio duration, out-of-range ASR score, or inverted timestamp
-- leaks past the quarantine boundary into BI-facing metrics.

select
    event_id,
    audio_duration_ms,
    pronunciation_score,
    wer_or_cer,
    attempted_at_utc,
    ingested_at_utc
from {{ ref('fct_speech_practice_events') }}
where
    audio_duration_ms <= 0
    or pronunciation_score < 0.0
    or pronunciation_score > 1.0
    or wer_or_cer < 0.0
    or wer_or_cer > 1.0
    or ingested_at_utc < attempted_at_utc
