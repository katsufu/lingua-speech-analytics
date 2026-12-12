-- Grain: 1 row per (native_language_code, target_language_code, proficiency_tier, played_reference_audio)
-- BI-ready Analytics Engineering mart quantifying how native reference audio and proficiency
-- relate to learner pronunciation scores and WER/CER across language pairs.

with events as (

    select * from {{ ref('fct_speech_practice_events') }}

),

summary as (

    select
        native_language_code
        || '|' || target_language_code
        || '|' || proficiency_tier
        || '|' || case
            when played_reference_audio then 'with_ref_audio'
            else 'no_ref_audio'
        end as performance_segment_key,
        native_language_code,
        target_language_code,
        proficiency_tier,
        played_reference_audio,
        count(*) as practice_event_count,
        count(distinct learner_id) as distinct_learner_count,
        count(distinct sentence_id) as distinct_sentence_count,
        round(avg(pronunciation_score), 4) as avg_pronunciation_score,
        round(avg(wer_or_cer), 4) as avg_wer_or_cer,
        round(avg(audio_duration_ms), 1) as avg_audio_duration_ms,
        sum(case when is_late_arrival then 1 else 0 end) as late_arrival_event_count

    from events
    group by
        native_language_code,
        target_language_code,
        proficiency_tier,
        played_reference_audio

)

select * from summary
order by
    native_language_code,
    target_language_code,
    proficiency_tier,
    played_reference_audio
