-- Dimension: one row per known station. What a dashboard joins to get a station name or capacity.

select
    station_id,
    station_code,
    station_name,
    lat,
    lon,
    capacity
from {{ ref('stg_station_information') }}
