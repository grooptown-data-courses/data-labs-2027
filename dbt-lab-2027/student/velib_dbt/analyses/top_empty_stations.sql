{{ config(enabled = false) }}  -- STEP 2.5: delete this line (the analysis is complete)

-- An analysis is SQL that dbt compiles (ref, source, macros work) but never builds.
-- Run it with:  dbt show --select top_empty_stations --limit 10      (Day 1: Part 2, step 2.3)
-- No LIMIT in the file: dbt show adds its own.
select
    dim.station_id,
    dim.station_name,
    sum(hourly.polls)                                        as polls,
    round(sum(hourly.empty_polls) / sum(hourly.polls), 4)    as empty_share
from {{ ref('mart_station_hourly') }} as hourly
inner join {{ ref('dim_stations') }} as dim
    on hourly.station_id = dim.station_id
group by dim.station_id, dim.station_name
order by empty_share desc, dim.station_id
