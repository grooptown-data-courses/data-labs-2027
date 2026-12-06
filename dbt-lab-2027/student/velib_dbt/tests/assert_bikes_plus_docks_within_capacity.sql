{{ config(enabled = false) }}  -- STEP 2.3: delete this line (the test is complete)

-- Bikes + free docks can be LOWER than the capacity (broken docks), never higher.
select fct.station_id, fct.polled_at, fct.bikes, fct.docks, dim.capacity
from {{ ref('fct_station_status') }} as fct
inner join {{ ref('dim_stations') }} as dim
    on fct.station_id = dim.station_id
where fct.bikes + fct.docks > dim.capacity
