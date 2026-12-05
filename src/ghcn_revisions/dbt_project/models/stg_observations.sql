-- Every raw observation of this version, one row per station, day and element. The year and element come
-- from the partition (NOAA keeps them only in the S3 path). Values stay in NOAA's tenths here.
{% set parts = var('partitions') %}
{% if parts | length == 0 %}
select null::varchar as station_id, null::date as obs_date, null::varchar as element, null::integer as year,
       null::bigint as raw_value, null::varchar as m_flag, null::varchar as q_flag, null::varchar as s_flag,
       null::varchar as obs_time
where false
{% else %}
{% for p in parts %}
select ID as station_id,
       strptime(DATE, '%Y%m%d')::date as obs_date,
       '{{ p.element }}' as element,
       {{ p.year }} as year,
       DATA_VALUE as raw_value,
       nullif(M_FLAG, '') as m_flag,
       nullif(Q_FLAG, '') as q_flag,
       nullif(S_FLAG, '') as s_flag,
       nullif(OBS_TIME, '') as obs_time
  from read_parquet({{ p.files_sql }})
{% if not loop.last %}union all{% endif %}
{% endfor %}
{% endif %}
