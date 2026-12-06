{{ config(enabled = false) }}  -- STEP 2.4: delete this line (nothing to fill: read it, it is the model of 2.4)

-- Hourly occupancy of every renting station, every day (Day 1: Part 2, step 2.2).

with renting_polls as (

    select
        fct.station_id,
        fct.poll_date,
        fct.poll_hour,
        fct.bikes,
        fct.bikes / dim.capacity                        as fill_rate,
        case when fct.bikes = 0 then 1 else 0 end       as is_empty
    from {{ ref('fct_station_status') }} as fct
    inner join {{ ref('dim_stations') }} as dim
        on fct.station_id = dim.station_id
    where fct.is_renting          -- a closed station with 0 bikes is not an "empty station" problem

)

select
    station_id,
    poll_date,
    poll_hour,
    count(*)                    as polls,
    round(avg(fill_rate), 3)    as avg_fill_rate,
    min(bikes)                  as min_bikes,
    sum(is_empty)               as empty_polls
from renting_polls
group by station_id, poll_date, poll_hour
