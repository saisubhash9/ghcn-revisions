-- One reading per station, day and element in the whole version.
select station_id, obs_date, element, count(*) as copies
  from {{ ref('stg_observations') }}
 group by all
having count(*) > 1
