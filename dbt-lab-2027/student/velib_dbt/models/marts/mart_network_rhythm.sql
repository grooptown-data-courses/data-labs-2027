{{ config(enabled = false) }}  -- STEP 2.5: delete this line once the 4 blanks are filled

-- The daily rhythm of the network: for each hour of the day, the share of renting stations that are
-- empty / full (Day 1: Part 2, step 2.4), with the business name of the day period (seed day_periods).

with renting_polls as (

    select
        fct.poll_hour,
        fct.bikes / dim.capacity                        as fill_rate,
        case when fct.bikes = 0 then 1 else 0 end       as is_empty,
        case when ____ then 1 else 0 end                as is_full        -- blank 1: when is a station full?
    from {{ ref('fct_station_status') }} as fct
    inner join {{ ref('dim_stations') }} as dim
        on fct.station_id = dim.station_id
    where fct.is_renting

),

by_hour as (

    select
        poll_hour,
        count(*)                    as polls,
        round(avg(fill_rate), 4)    as avg_fill_rate,
        round(____, 4)              as empty_share,                        -- blank 2: average of what?
        round(avg(is_full), 4)      as full_share
    from renting_polls
    group by ____                                                         -- blank 3

)

select
    by_hour.poll_hour,
    periods.period,
    by_hour.polls,
    by_hour.avg_fill_rate,
    by_hour.empty_share,
    by_hour.full_share
from by_hour
left join {{ ref('____') }} as periods                                    -- blank 4: a seed is ref()-ed like a model
    on by_hour.poll_hour = periods.hour
