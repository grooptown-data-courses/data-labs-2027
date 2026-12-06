-- PART 4. A ROBUST incremental model:
--   1. select the rows LOADED since the last run (load time, not event time): late polls are not missed;
--   2. MERGE them on the business key: a poll delivered twice updates its row instead of duplicating it.
{{ config(
    enabled = var('part4_live'),
    materialized = 'incremental',
    incremental_strategy = 'merge',
    unique_key = ['station_id', 'polled_at_epoch']
) }}

with new_rows as (

    select * from {{ ref('stg_live_station_status') }}
    {% if is_incremental() %}
    where loaded_at > (select max(loaded_at) from {{ this }})
    {% endif %}

),

deduplicated as (

    -- a batch can itself contain the same poll twice: keep one copy BEFORE merging
    select *, row_number() over (partition by station_id, polled_at_epoch order by source_file) as copy_number
    from new_rows

)

select station_id, polled_at, polled_at_epoch, bikes, docks, is_renting, source_file, batch_id, loaded_at
from deduplicated
where copy_number = 1
