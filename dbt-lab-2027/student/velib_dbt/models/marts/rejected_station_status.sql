{{ config(enabled = false) }}  -- STEP 2.2: delete this line once the blank is filled

-- Quarantine: the rows that failed a business rule, with the reason. Someone must look at them.

select
    station_id,
    polled_at,
    bikes,
    docks,
    capacity,
    reject_reason,
    source_file
from {{ ref('int_station_status_checked') }}
where ____                                      -- blank: the opposite of fct_station_status
