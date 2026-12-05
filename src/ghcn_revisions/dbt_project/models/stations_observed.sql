{{ config(materialized='table') }}
-- Stations that have any observation in this version, with their metadata and coverage: what a station
-- search needs, small enough to keep as a table. Stations NOAA lists without metadata keep null names.
select o.station_id,
       s.name,
       s.state,
       s.latitude,
       s.longitude,
       s.elevation_m,
       min(o.obs_date) as first_date,
       max(o.obs_date) as last_date,
       count(*) filter (where o.element = 'TMAX') as tmax_days,
       count(*) filter (where o.element = 'TMIN') as tmin_days,
       count(*) filter (where o.element = 'PRCP') as prcp_days
  from {{ ref('stg_observations') }} o
  left join {{ ref('stg_stations') }} s using (station_id)
 group by all
