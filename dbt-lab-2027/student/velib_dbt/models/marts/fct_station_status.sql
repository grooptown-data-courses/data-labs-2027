{{ config(enabled = false) }}  -- STEP 2.2: delete this line once the blank is filled

-- Fact: the VALID polls only (Day 1: the fmt layer). One row per (station, poll).

select
    station_id,
    polled_at,
    polled_at_epoch,
    cast(polled_at as date)         as poll_date,
    extract(hour from polled_at)    as poll_hour,
    bikes,
    mechanical_bikes,
    ebikes,
    docks,
    is_installed,
    is_renting,
    is_returning,
    last_reported_at
from {{ ref('int_station_status_checked') }}
where ____                                      -- blank: keep the valid rows only
