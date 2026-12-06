-- PART 4. Same check on the NAIVE model, as a WARNING: it documents the late-data bug instead of breaking the build.
{{ config(enabled = var('part4_live'), severity = 'warn') }}
with delivered as (
    select count(*) as n from (select distinct station_id, polled_at_epoch from {{ ref('stg_live_station_status') }})
),
built as (
    select count(*) as n from {{ ref('live_polls_naive') }}
)
select delivered.n as delivered_polls, built.n as rows_in_naive, delivered.n - built.n as missing_rows
from delivered, built
where delivered.n <> built.n
