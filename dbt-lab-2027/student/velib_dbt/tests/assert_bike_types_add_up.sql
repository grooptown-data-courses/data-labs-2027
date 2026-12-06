{{ config(enabled = false) }}  -- STEP 2.3: delete this line (the test is complete)

-- Singular test: a test is a query that returns the BAD rows. 0 rows = pass.
-- Mechanical + electric bikes must add up to the number of bikes available.
select station_id, polled_at, bikes, mechanical_bikes, ebikes
from {{ ref('fct_station_status') }}
where mechanical_bikes + ebikes <> bikes
