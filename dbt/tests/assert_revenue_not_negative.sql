-- Singular test: returns rows only if something is wrong.
select * from {{ ref('fct_daily_zone_trips') }} where revenue < 0
