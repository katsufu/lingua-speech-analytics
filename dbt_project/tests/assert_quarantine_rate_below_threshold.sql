-- Singular test: Quarantine rate circuit-breaker.
-- Fails if more than 20% of deduplicated speech events are quarantined,
-- alerting engineers early to upstream mobile SDK or ASR pipeline regressions.

with rates as (

    select
        count(*) as total_events,
        sum(case when not is_valid_event then 1 else 0 end) as quarantined_events,
        cast(sum(case when not is_valid_event then 1 else 0 end) as double)
        / nullif(count(*), 0) as quarantine_rate
    from {{ ref('int_app_speech__events_validated') }}

)

select
    total_events,
    quarantined_events,
    round(quarantine_rate, 4) as quarantine_rate
from rates
where quarantine_rate > 0.20
