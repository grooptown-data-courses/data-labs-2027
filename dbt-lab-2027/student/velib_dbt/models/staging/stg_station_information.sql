-- Staging of the station reference data: rename only (the reference file has no duplicates: tested on the source).

select
    station_id,
    station_code,
    name        as station_name,
    lat,
    lon,
    capacity
from {{ source('velib_landing', 'station_information') }}
