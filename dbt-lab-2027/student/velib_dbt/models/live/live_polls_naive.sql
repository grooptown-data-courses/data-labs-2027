-- PART 4. A NAIVE incremental model: on each run, only polls NEWER (event time) than the newest one already loaded.
-- Looks right... until data arrives late. Compare with live_polls.sql.
{{ config(
    enabled = var('part4_live'),
    materialized = 'incremental',
    incremental_strategy = 'append'
) }}

with new_rows as (

    select * from {{ ref('stg_live_station_status') }}
    {% if is_incremental() %}
    -- {{ this }} = the table built by the previous runs
    where polled_at_epoch > (select max(polled_at_epoch) from {{ this }})
    {% endif %}

),

deduplicated as (

    select *, row_number() over (partition by station_id, polled_at_epoch order by source_file) as copy_number
    from new_rows

)

select station_id, polled_at, polled_at_epoch, bikes, docks, is_renting, source_file, batch_id, loaded_at
from deduplicated
where copy_number = 1
