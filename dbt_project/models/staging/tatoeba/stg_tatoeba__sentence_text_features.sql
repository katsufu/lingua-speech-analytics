with source as (

    select * from {{ source('tatoeba_raw', 'raw_sentence_text_features') }}

),

renamed as (

    select
        cast(sentence_id as bigint) as sentence_id,
        cast(char_count as integer) as char_count,
        cast(whitespace_token_count as integer) as whitespace_token_count,
        cast(cjk_char_count as integer) as cjk_char_count,
        cast(latin_char_count as integer) as latin_char_count,
        cast(has_nordic_diacritics as boolean) as has_nordic_diacritics,
        cast(digit_count as integer) as digit_count

    from source

)

select * from renamed
