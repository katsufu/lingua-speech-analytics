with source as (

    select * from {{ source('app_speech_raw', 'raw_speech_practice_events') }}

),

renamed as (

    select
        trim(cast(event_id as varchar)) as event_id,
        trim(cast(learner_id as varchar)) as learner_id,
        cast(sentence_id as bigint) as sentence_id,
        lower(trim(cast(device_os as varchar))) as device_os,
        trim(cast(audio_uri as varchar)) as audio_uri,
        cast(audio_duration_ms as integer) as audio_duration_ms,
        cast(pronunciation_score as double) as pronunciation_score,
        cast(wer_or_cer as double) as wer_or_cer,
        cast(played_reference_audio as boolean) as played_reference_audio,
        try_cast(trim(cast(attempted_at as varchar)) as timestamp) as attempted_at_utc,
        try_cast(trim(cast(ingested_at as varchar)) as timestamp) as ingested_at_utc

    from source

)

select * from renamed
