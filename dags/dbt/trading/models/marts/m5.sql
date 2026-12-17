-- 5-minute bars for consumers. View: always current, no copy of the ~260 M rows.
-- Only bars on the 5-minute grid: EODHD also delivers ~5.8 K single flat prints between bars (e.g. 19:01:34; indices,
-- XETRA closing auction at ~17:35 Berlin), almost all without volume. They stay in core but are no 5-minute bars.
{{ config(tags=['intraday']) }}

select
    companyid,
    eodhdcode,
    rundatetime,
    openvalue  as open,
    highvalue  as high,
    lowvalue   as low,
    closevalue as close,
    volume,
    updatetime
from {{ source('core', 'tradingm5fact') }}
where rundatetime = date_bin('5 minutes', rundatetime, timestamp '2000-01-01')
