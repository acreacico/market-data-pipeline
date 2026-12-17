-- 5-minute bars for consumers. View: always current, no copy of the ~260 M rows.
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
