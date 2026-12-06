{{ config(enabled = false) }}  -- STEP 2.1: delete this line once the 4 blanks (____) are filled

-- Intermediate: apply the business rules of Day 1 (Part 1, step 1.6). Every row gets a reject_reason,
-- NULL when the row is valid. Rows are flagged, never silently dropped: marts split valid and rejected rows.

with polls as (

    select * from {{ ref('stg_station_status') }}

),

stations as (

    select station_id, capacity from {{ ref('____') }}                -- blank 1: which model holds the capacity?

)

select
    polls.*,
    stations.capacity,
    case
        when stations.capacity is null              then 'unknown_station'   -- not in the reference data
        when ____                                   then 'negative_value'    -- blank 2: bikes OR docks below 0
        when ____                                   then 'over_capacity'     -- blank 3
    end as reject_reason
from polls
____ join stations                                                     -- blank 4: inner or left? (think: unknown stations)
    on polls.station_id = stations.station_id
