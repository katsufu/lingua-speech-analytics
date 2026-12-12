with source as (

    select * from {{ source('tatoeba_raw', 'raw_sentences') }}

),

renamed as (

    select
        cast(sentence_id as bigint) as sentence_id,
        lower(trim(cast(lang as varchar))) as language_code,
        trim(cast(text as varchar)) as sentence_text,
        nullif(trim(cast(username as varchar)), '') as contributor_username,
        try_cast(
            nullif(trim(cast(date_added as varchar)), '0000-00-00 00:00:00')
            as timestamp
        ) as created_at_utc,
        try_cast(
            nullif(trim(cast(date_last_modified as varchar)), '0000-00-00 00:00:00')
            as timestamp
        ) as updated_at_utc

    from source

)

select * from renamed
