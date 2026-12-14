-- Impossible bars (high < low, open/close outside high-low) among the last 30 days.
-- Recent window only: history holds ~11 K such bars from EODHD, almost all of ended Frankfurt listings.
-- A few single bad bars are source errors (warn); many point to a broken load (error).
{{ config(warn_if='>0', error_if='>10') }}

select companyid, eodhdcode, rundate, open, high, low, close
from {{ ref('eod') }}
where rundate >= current_date - 30
  and (high < low
       or open  not between low and high
       or close not between low and high)
