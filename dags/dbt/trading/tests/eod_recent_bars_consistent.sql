-- Impossible bars (high < low, open/close outside high-low) of active companies among the last 30 days.
-- Recent window + active only: history holds ~11 K such bars from EODHD, almost all of ended listings, and
-- ended companies are no longer loaded.
-- A few single bad bars are source errors (warn); many point to a broken load (error).
{{ config(warn_if='>0', error_if='>10') }}

select e.companyid, e.eodhdcode, e.rundate, e.open, e.high, e.low, e.close
from {{ ref('eod') }} e
join {{ source('core', 'companyref') }} c on c.companyid = e.companyid
where c.enddate is null
  and e.rundate >= current_date - 30
  and (e.high < e.low
       or e.open  not between e.low and e.high
       or e.close not between e.low and e.high)
