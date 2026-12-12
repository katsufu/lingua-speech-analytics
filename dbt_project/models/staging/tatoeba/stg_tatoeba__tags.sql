with source as (

    select * from {{ source('tatoeba_raw', 'raw_tags') }}

),

renamed as (

    select
        cast(sentence_id as bigint) as sentence_id,
        trim(cast(tag_name as varchar)) as tag_name_raw,
        lower(trim(replace(cast(tag_name as varchar), '@', ''))) as tag_name_normalized

    from source

)

select * from renamed
