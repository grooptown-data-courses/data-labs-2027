{{ config(enabled = false) }}  -- PART 3, option A: delete this line once the 5 blanks (____) are filled

-- Open task A: one row each time a RENTING station becomes empty or stops being empty.
-- Columns: station_id, polled_at, polled_at_epoch, event ('became_empty' / 'no_longer_empty').
-- Build it in two small CTEs: first the renting polls, then each poll next to the previous poll of the same station.

with renting_polls as (

    select station_id, polled_at, polled_at_epoch, bikes
    from {{ ref('____') }}                                   -- blank 1: the model of the VALID polls (Step 2.2)
    where is_renting

),

with_previous as (

    select
        station_id,
        polled_at,
        polled_at_epoch,
        bikes,
        lag(bikes) over (partition by ____ order by ____) as prev_bikes   -- blanks 2-3: per station, in poll order
    from renting_polls

)

select
    station_id,
    polled_at,
    polled_at_epoch,
    case
        when prev_bikes > 0 and bikes = 0 then 'became_empty'
        when ____                         then 'no_longer_empty'          -- blank 4: the opposite move
    end as event
from with_previous
where ____                                                               -- blank 5: keep only the rows with an event
