-- Grain: 1 row per undirected language_pair (e.g., 'eng-jpn', 'eng-swe', 'jpn-swe')
-- Executive/content-strategy mart measuring translation link symmetry and reference audio gaps.

with pairs as (

    select * from {{ ref('int_tatoeba__translation_pairs') }}

),

aggregated as (

    select
        language_pair,
        count(*) as total_translation_pairs,
        sum(case when is_bidirectional then 1 else 0 end) as bidirectional_pair_count,
        sum(case when not is_bidirectional then 1 else 0 end) as unidirectional_pair_count,
        round(
            cast(sum(case when is_bidirectional then 1 else 0 end) as double)
            / nullif(count(*), 0),
            4
        ) as bidirectional_pair_rate,
        sum(case when both_have_reference_audio then 1 else 0 end) as both_audio_pair_count,
        sum(case when either_has_reference_audio then 1 else 0 end) as either_audio_pair_count,
        round(
            cast(sum(case when both_have_reference_audio then 1 else 0 end) as double)
            / nullif(count(*), 0),
            4
        ) as both_audio_coverage_rate,
        sum(
            case when either_needs_native_check then 1 else 0 end
        ) as needs_native_check_pair_count,
        sum(
            case
                when is_bidirectional
                    and both_have_reference_audio
                    and not either_needs_native_check
                    then 1
                else 0
            end
        ) as clean_audio_ready_pair_count

    from pairs
    group by language_pair

)

select * from aggregated
order by language_pair
