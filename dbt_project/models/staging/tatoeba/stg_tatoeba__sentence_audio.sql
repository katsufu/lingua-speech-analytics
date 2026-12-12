with source as (

    select * from {{ source('tatoeba_raw', 'raw_sentence_audio') }}

),

renamed as (

    select
        cast(sentence_id as bigint) as sentence_id,
        nullif(trim(cast(audio_id as varchar)), '') as audio_id,
        nullif(trim(cast(username as varchar)), '') as speaker_username,
        nullif(trim(cast(license as varchar)), '') as audio_license,
        nullif(trim(cast(attribution_url as varchar)), '') as attribution_url

    from source

)

select * from renamed
