{% if var('stations_sql') %}
select * from read_parquet({{ var('stations_sql') }})
{% else %}
select null::varchar as station_id, null::double as latitude, null::double as longitude, null::double as elevation_m,
       null::varchar as state, null::varchar as name, null::varchar as gsn_flag, null::varchar as hcn_crn_flag,
       null::varchar as wmo_id
where false
{% endif %}
