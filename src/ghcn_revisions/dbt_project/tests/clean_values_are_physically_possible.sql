-- A scale tripwire, not a weather filter: the bounds sit outside every real GHCN extreme (about -89 °C to
-- 57 °C, and under 2,000 mm of rain in a day), so a failure means a unit or parsing mistake.
select * from {{ ref('obs_clean') }}
 where (element in ('TMAX', 'TMIN') and value not between -95 and 60)
    or (element = 'PRCP' and value not between 0 and 2000)
