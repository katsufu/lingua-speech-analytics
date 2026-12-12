-- Grain: 1 row per sentence_id
-- Content operations dimension table combining enriched Tatoeba sentences
-- with cross-language translation connectivity and production-readiness flags.

with sentences as (

    select * from {{ ref('int_tatoeba__sentences_enriched') }}

),

languages as (

    select * from {{ ref('language_metadata') }}

),

translation_edges as (

    select
        sentence_id_a as sentence_id,
        is_bidirectional
    from {{ ref('int_tatoeba__translation_pairs') }}

    union all

    select
        sentence_id_b as sentence_id,
        is_bidirectional
    from {{ ref('int_tatoeba__translation_pairs') }}

),

translation_counts as (

    select
        sentence_id,
        count(*) as translation_count,
        sum(case when is_bidirectional then 1 else 0 end) as bidirectional_translation_count
    from translation_edges
    group by sentence_id

),

final as (

    select
        s.sentence_id,
        s.language_code,
        l.language_name_en,
        l.language_family,
        l.writing_system,
        l.is_space_delimited,
        l.is_nordic_language,
        s.sentence_text,
        s.contributor_username,
        s.created_at_utc,
        s.updated_at_utc,

        s.char_count,
        s.whitespace_token_count,
        s.cjk_char_count,
        s.latin_char_count,
        s.has_nordic_diacritics,
        s.digit_count,
        s.length_difficulty_tier,

        s.tag_count,
        s.needs_native_check,
        s.is_proverb,
        s.is_colloquial,

        s.reference_audio_count,
        s.has_reference_audio,
        s.has_cc0_audio,

        coalesce(tc.translation_count, 0) as translation_count,
        coalesce(tc.bidirectional_translation_count, 0) as bidirectional_translation_count,
        coalesce(tc.translation_count, 0) = 0 as is_orphan_sentence,

        -- Actionable flag for curriculum/content teams: ready for guided speech drills
        (
            s.has_reference_audio
            and not s.needs_native_check
            and coalesce(tc.translation_count, 0) > 0
        ) as is_production_ready_content

    from sentences as s
    left join languages as l
        on s.language_code = l.language_code
    left join translation_counts as tc
        on s.sentence_id = tc.sentence_id

)

select * from final
