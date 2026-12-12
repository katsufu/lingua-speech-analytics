-- Singular test: Canonical undirected cross-language invariant on translation pairs.
-- Fails if any self-link, reversed ordering (a >= b), or same-language pair slips through.

select
    translation_pair_key,
    sentence_id_a,
    sentence_id_b,
    language_code_a,
    language_code_b
from {{ ref('int_tatoeba__translation_pairs') }}
where
    sentence_id_a >= sentence_id_b
    or language_code_a = language_code_b
