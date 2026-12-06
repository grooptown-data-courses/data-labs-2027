{{ config(enabled = false) }}  -- STEP 2.3: delete this line once the 2 blanks are filled

-- Reconciliation: every staged row is either valid (fct) or rejected (quarantine). No row silently lost.
-- A singular test returns the BAD rows: here, one row if the counts do not add up, no row if they do.
with counts as (
    select
        (select count(*) from {{ ref('stg_station_status') }})       as staged,
        (select count(*) from {{ ref('____') }})                     as valid,       -- blank 1
        (select count(*) from {{ ref('rejected_station_status') }})  as rejected
)
select * from counts
where ____                                                                           -- blank 2
