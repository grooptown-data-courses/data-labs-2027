-- Staging: one clean row per (station, poll). Rename, convert types, remove duplicates. NO business rule here.
-- Day 1 twin: Part 1, steps 1.3 (flatten/rename) and 1.4 (dropDuplicates).

with source as (

    select * from {{ source('velib_landing', 'station_status') }}

),

renamed as (

    select
        station_id,
        station_code,
        {{ epoch_to_paris_time('feed_last_updated') }}  as polled_at,          -- Paris local time, like Day 1
        feed_last_updated                               as polled_at_epoch,    -- kept: handy to compute durations
        num_bikes_available                             as bikes,
        num_mechanical                                  as mechanical_bikes,
        num_ebike                                       as ebikes,
        num_docks_available                             as docks,
        is_installed = 1                                as is_installed,       -- 0/1 in the feed -> boolean
        is_renting = 1                                  as is_renting,
        is_returning = 1                                as is_returning,
        {{ epoch_to_paris_time('last_reported') }}      as last_reported_at,
        _source_file                                    as source_file
    from source

),

numbered as (

    -- A retried poll (*_retry.json) is delivered twice with the same content.
    -- Number the copies of each (station, poll) and keep the first one.
    select
        *,
        row_number() over (
            partition by station_id, polled_at_epoch
            order by source_file
        ) as copy_number
    from renamed

)

select
    station_id,
    station_code,
    polled_at,
    polled_at_epoch,
    bikes,
    mechanical_bikes,
    ebikes,
    docks,
    is_installed,
    is_renting,
    is_returning,
    last_reported_at,
    source_file
from numbered
where copy_number = 1
