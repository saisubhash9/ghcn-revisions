-- Nothing is lost between the raw and clean layers: every raw row is either clean or NOAA-flagged.
select raw.n as raw_rows, clean.n as clean_rows, flagged.n as flagged_rows
  from (select count(*) as n from {{ ref('stg_observations') }}) raw,
       (select count(*) as n from {{ ref('obs_clean') }}) clean,
       (select count(*) as n from {{ ref('stg_observations') }} where q_flag is not null) flagged
 where raw.n <> clean.n + flagged.n
