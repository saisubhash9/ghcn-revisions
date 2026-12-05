{{ config(severity='warn') }}
-- NOAA's internal consistency check flags most of these; a few unflagged ones are counted, not blocking.
select * from {{ ref('station_daily') }} where tmin_c > tmax_c
