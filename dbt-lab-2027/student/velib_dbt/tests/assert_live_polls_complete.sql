-- PART 4. The incremental table must hold exactly the distinct polls delivered so far (= what a full rebuild gives).
{{ config(enabled = var('part4_live')) }}
with delivered as (
    select count(*) as n from (select distinct station_id, polled_at_epoch from {{ ref('stg_live_station_status') }})
),
built as (
    select count(*) as n from {{ ref('live_polls') }}
)
select delivered.n as delivered_polls, built.n as rows_in_live_polls
from delivered, built
where delivered.n <> built.n
