-- One row per station and day, the shape the chart reads.
select station_id,
       obs_date,
       max(value) filter (where element = 'TMAX') as tmax_c,
       max(value) filter (where element = 'TMIN') as tmin_c,
       max(value) filter (where element = 'PRCP') as prcp_mm
  from {{ ref('obs_clean') }}
 group by station_id, obs_date
