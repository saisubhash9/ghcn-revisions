-- -9999 meant "missing" in NOAA's old text format. It never appeared in the Parquet; if it ever does, it must
-- not reach the clean layer as a reading.
select * from {{ ref('stg_observations') }} where raw_value = -9999 and q_flag is null
