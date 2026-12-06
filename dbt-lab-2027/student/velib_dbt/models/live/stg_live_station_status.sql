{{ config(enabled = var('part4_live')) }}
-- PART 4. Staging of the live feed: same renaming as stg_station_status, plus the two loader columns.
-- No deduplication here on purpose: the incremental models below must deal with late duplicates.

select
    station_id,
    {{ epoch_to_paris_time('feed_last_updated') }}  as polled_at,
    feed_last_updated                               as polled_at_epoch,     -- EVENT time (when the poll happened)
    num_bikes_available                             as bikes,
    num_docks_available                             as docks,
    is_renting = 1                                  as is_renting,
    _source_file                                    as source_file,
    _batch_id                                       as batch_id,
    _loaded_at                                      as loaded_at            -- LOAD time (when the row arrived)
from {{ source('velib_live', 'station_status') }}
