with source as (

    select * from {{ source('tatoeba_raw', 'raw_links') }}

),

renamed as (

    select
        cast(sentence_id as bigint) as sentence_id,
        cast(translation_id as bigint) as translation_sentence_id

    from source

)

select * from renamed
