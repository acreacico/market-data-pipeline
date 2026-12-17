-- One-off validation: dbt m15/h1 vs the migrated Supabase tables in schema legacy (EODHD's own 15m/1h bars).
-- Compile with `dbt compile --select compare_legacy_intraday` and run the SQL from target/compiled.
-- Compared over the legacy period and companies only; legacy prices rounded to 2 decimals like ours.
-- Expected differences: legacy 1h keeps EODHD's separate closing-auction bar (16:30 UTC XETRA/PA, 20:00 UTC US)
-- and an odd pre-open first hour on XETRA/PA; our bars are built from cleaned M5 (auction folded into the last hour).
with
legacy as (
    select 'm15' as tf, companyid, rundatetime, openvalue, highvalue, lowvalue, closevalue, volume
    from {{ source('legacy', 'tradingintraday15minfact') }}
    where companyid is not null
    union all
    select 'h1', companyid, rundatetime, openvalue, highvalue, lowvalue, closevalue, volume
    from {{ source('legacy', 'tradingintraday1hfact') }}
    where companyid is not null
),
scope as (
    select tf, companyid, min(rundatetime) as lo, max(rundatetime) as hi
    from legacy
    group by tf, companyid
),
new as (
    select 'm15' as tf, n.companyid, n.rundatetime, n.open, n.high, n.low, n.close, n.volume
    from {{ ref('m15') }} n
    join scope s on s.tf = 'm15' and s.companyid = n.companyid and n.rundatetime between s.lo and s.hi
    union all
    select 'h1', n.companyid, n.rundatetime, n.open, n.high, n.low, n.close, n.volume
    from {{ ref('h1') }} n
    join scope s on s.tf = 'h1' and s.companyid = n.companyid and n.rundatetime between s.lo and s.hi
),
pairs as (
    select coalesce(n.tf, l.tf) as tf, n.open, n.high, n.low, n.close, n.volume,
           round(l.openvalue, 2) as lopen, round(l.highvalue, 2) as lhigh, round(l.lowvalue, 2) as llow,
           round(l.closevalue, 2) as lclose, l.volume as lvolume,
           (n.tf is not null) as in_new, (l.tf is not null) as in_legacy
    from new n
    full join legacy l
      on l.tf = n.tf and l.companyid = n.companyid and l.rundatetime = n.rundatetime
)
select tf,
       count(*) filter (where in_new and in_legacy)                                   as both,
       count(*) filter (where in_new and not in_legacy)                               as only_new,
       count(*) filter (where in_legacy and not in_new)                               as only_legacy,
       count(*) filter (where in_new and in_legacy and open   is distinct from lopen)  as open_diff,
       count(*) filter (where in_new and in_legacy and high   is distinct from lhigh)  as high_diff,
       count(*) filter (where in_new and in_legacy and low    is distinct from llow)   as low_diff,
       count(*) filter (where in_new and in_legacy and close  is distinct from lclose) as close_diff,
       count(*) filter (where in_new and in_legacy and volume is distinct from lvolume) as volume_diff
from pairs
group by tf
order by tf
