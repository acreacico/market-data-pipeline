-- One-off validation: dbt weekly/monthly vs the migrated Supabase tables in schema legacy.
-- Compile with `dbt compile --select compare_legacy` and run the SQL from target/compiled.
-- legacy prices have 4 decimals, ours 2: compared after rounding legacy to 2.
with pairs as (
    select 'weekly' as tf, n.companyid, n.rundate, n.open, n.high, n.low, n.close, n.volume, n.tradingdays,
           l.openvalue, l.highvalue, l.lowvalue, l.closevalue, l.volume as lvolume, l.tradingdayscnt,
           (n.companyid is not null) as in_new, (l.companyid is not null) as in_legacy
    from {{ ref('weekly') }} n
    full join {{ source('legacy', 'tradingweeklyfact') }} l
      on l.companyid = n.companyid and l.yearweek = n.rundate
    union all
    select 'monthly', n.companyid, n.rundate, n.open, n.high, n.low, n.close, n.volume, n.tradingdays,
           l.openvalue, l.highvalue, l.lowvalue, l.closevalue, l.volume, l.tradingdayscnt,
           (n.companyid is not null), (l.companyid is not null)
    from {{ ref('monthly') }} n
    full join {{ source('legacy', 'tradingmonthlyfact') }} l
      on l.companyid = n.companyid and l.yearmonth = n.rundate
)
select tf,
       count(*) filter (where in_new and in_legacy)                                   as both,
       count(*) filter (where in_new and not in_legacy)                               as only_new,
       count(*) filter (where in_legacy and not in_new)                               as only_legacy,
       count(*) filter (where in_new and in_legacy and open  is distinct from round(openvalue, 2))  as open_diff,
       count(*) filter (where in_new and in_legacy and high  is distinct from round(highvalue, 2))  as high_diff,
       count(*) filter (where in_new and in_legacy and low   is distinct from round(lowvalue, 2))   as low_diff,
       count(*) filter (where in_new and in_legacy and close is distinct from round(closevalue, 2)) as close_diff,
       count(*) filter (where in_new and in_legacy and volume <> lvolume)                           as volume_diff,
       count(*) filter (where in_new and in_legacy and tradingdays <> tradingdayscnt)               as days_diff
from pairs
group by tf
order by tf
