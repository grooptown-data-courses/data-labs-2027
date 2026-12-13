{{ config(enabled = false) }}  -- PART 3, option B: delete this line once the 4 blanks (____) are filled

-- Open task B: the feed is polled every 5 minutes. Return each poll that comes MORE than 7.5 minutes after the
-- previous one, with the gap in minutes. Holes are real, so this test only WARNS (it documents the problem).
{{ config(severity = 'warn') }}

with polls as (
    select distinct polled_at, polled_at_epoch           -- one row per poll of the network, not per station
    from {{ ref('____') }}                               -- blank 1: the model of the valid polls
),

with_previous as (
    select
        polled_at,
        polled_at_epoch,
        lag(polled_at_epoch) over (order by ____) as prev_epoch   -- blank 2: no partition by, the feed is one sequence
    from polls
)

select
    polled_at                                       as poll_after_gap,
    round((polled_at_epoch - prev_epoch) / ____, 1) as gap_minutes     -- blank 3: seconds -> minutes
from with_previous
where polled_at_epoch - prev_epoch > ____                            -- blank 4: 7.5 minutes, in seconds
