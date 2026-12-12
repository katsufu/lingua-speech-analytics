-- Grain: 1 row per sentence_id
-- Combines immutable Tatoeba raw sentences with Python NLP text features (案 A),
-- pre-aggregated tags, and pre-aggregated native reference audio metadata.
-- Pre-aggregating 1:N child tables (tags, audio) before joining prevents row fan-out.

with sentences as (

    select * from {{ ref('stg_tatoeba__sentences') }}

),

text_features as (

    select * from {{ ref('stg_tatoeba__sentence_text_features') }}

),

tags_agg as (

    select
        sentence_id,
        count(distinct tag_name_normalized) as tag_count,
        max(
            case when tag_name_normalized = 'needs native check' then 1 else 0 end
        ) = 1 as needs_native_check,
        max(
            case when tag_name_normalized = 'proverb' then 1 else 0 end
        ) = 1 as is_proverb,
        max(
            case when tag_name_normalized = 'colloquial' then 1 else 0 end
        ) = 1 as is_colloquial

    from {{ ref('stg_tatoeba__tags') }}
    group by sentence_id

),

audio_agg as (

    select
        sentence_id,
        count(*) as reference_audio_count,
        max(
            case when upper(coalesce(audio_license, '')) = 'CC0' then 1 else 0 end
        ) = 1 as has_cc0_audio

    from {{ ref('stg_tatoeba__sentence_audio') }}
    group by sentence_id

),

joined as (

    select
        s.sentence_id,
        s.language_code,
        s.sentence_text,
        s.contributor_username,
        s.created_at_utc,
        s.updated_at_utc,

        tf.char_count,
        tf.whitespace_token_count,
        tf.cjk_char_count,
        tf.latin_char_count,
        tf.has_nordic_diacritics,
        tf.digit_count,

        coalesce(t.tag_count, 0) as tag_count,
        coalesce(t.needs_native_check, false) as needs_native_check,
        coalesce(t.is_proverb, false) as is_proverb,
        coalesce(t.is_colloquial, false) as is_colloquial,

        coalesce(a.reference_audio_count, 0) as reference_audio_count,
        coalesce(a.reference_audio_count, 0) > 0 as has_reference_audio,
        coalesce(a.has_cc0_audio, false) as has_cc0_audio,

        -- Business-facing difficulty proxy kept in dbt SQL (not hardcoded in Python).
        -- Uses character count for Japanese (non-space-delimited) and token count for eng/swe.
        case
            when s.language_code = 'jpn' then
                case
                    when tf.char_count <= 10 then 'short'
                    when tf.char_count <= 22 then 'medium'
                    else 'long'
                end
            else
                case
                    when tf.whitespace_token_count <= 4 then 'short'
                    when tf.whitespace_token_count <= 8 then 'medium'
                    else 'long'
                end
        end as length_difficulty_tier

    from sentences as s
    left join text_features as tf
        on s.sentence_id = tf.sentence_id
    left join tags_agg as t
        on s.sentence_id = t.sentence_id
    left join audio_agg as a
        on s.sentence_id = a.sentence_id

)

select * from joined
