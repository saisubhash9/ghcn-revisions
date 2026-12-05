-- Readings that passed NOAA's quality checks (a blank Q flag means passed), in real units:
-- °C for TMAX and TMIN, mm for PRCP. Trace precipitation (M flag 'T', recorded as 0) is kept and marked.
select station_id,
       obs_date,
       element,
       raw_value / 10.0 as value,
       m_flag = 'T' as is_trace,
       m_flag,
       s_flag,
       obs_time
  from {{ ref('stg_observations') }}
 where q_flag is null
