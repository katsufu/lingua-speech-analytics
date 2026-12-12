-- Grain: 1 row per unique undirected cross-language translation pair (sentence_id_a < sentence_id_b)
-- Canonicalizes bidirectional Tatoeba links into a single undirected edge while tracking
-- whether both directions exist (is_bidirectional), preventing double-counting in pair coverage.

with links as (

    select
        sentence_id,
        translation_sentence_id
    from {{ ref('stg_tatoeba__links') }}
    where sentence_id != translation_sentence_id

),

canonical_edges as (

    select
        case
            when sentence_id < translation_sentence_id then sentence_id
            else translation_sentence_id
        end as sentence_id_a,
        case
            when sentence_id < translation_sentence_id then translation_sentence_id
            else sentence_id
        end as sentence_id_b,
        case
            when sentence_id < translation_sentence_id then 'a_to_b'
            else 'b_to_a'
        end as edge_direction

    from links

),

undirected_pairs as (

    select
        sentence_id_a,
        sentence_id_b,
        count(*) as raw_link_row_count,
        count(distinct edge_direction) = 2 as is_bidirectional

    from canonical_edges
    group by sentence_id_a, sentence_id_b

),

sentences as (

    select
        sentence_id,
        language_code,
        has_reference_audio,
        needs_native_check,
        length_difficulty_tier
    from {{ ref('int_tatoeba__sentences_enriched') }}

),

enriched_pairs as (

    select
        cast(p.sentence_id_a as varchar) || '-' || cast(p.sentence_id_b as varchar) as translation_pair_key,
        p.sentence_id_a,
        p.sentence_id_b,
        sa.language_code as language_code_a,
        sb.language_code as language_code_b,
        case
            when sa.language_code < sb.language_code
                then sa.language_code || '-' || sb.language_code
            else sb.language_code || '-' || sa.language_code
        end as language_pair,
        p.raw_link_row_count,
        p.is_bidirectional,
        (sa.has_reference_audio and sb.has_reference_audio) as both_have_reference_audio,
        (sa.has_reference_audio or sb.has_reference_audio) as either_has_reference_audio,
        (sa.needs_native_check or sb.needs_native_check) as either_needs_native_check

    from undirected_pairs as p
    inner join sentences as sa
        on p.sentence_id_a = sa.sentence_id
    inner join sentences as sb
        on p.sentence_id_b = sb.sentence_id
    where sa.language_code != sb.language_code

)

select * from enriched_pairs
