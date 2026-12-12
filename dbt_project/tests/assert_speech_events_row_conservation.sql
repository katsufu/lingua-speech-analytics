-- Singular test: Data conservation invariant across the valid/quarantine split.
-- Fails if (valid fact rows + quarantine rows) != deduplicated intermediate rows,
-- catching silent row loss or overlapping filter predicates immediately.

with counts as (

    select
        (select count(*) from {{ ref('int_app_speech__events_validated') }}) as total_validated,
        (select count(*) from {{ ref('fct_speech_practice_events') }}) as valid_fact_count,
        (select count(*) from {{ ref('mart_speech_events_quarantine') }}) as quarantine_count

)

select
    total_validated,
    valid_fact_count,
    quarantine_count,
    (valid_fact_count + quarantine_count) - total_validated as row_discrepancy
from counts
where (valid_fact_count + quarantine_count) != total_validated
