-- Daily bars for consumers. View: always current, no copy of the 4.4 M rows.
select
    companyid,
    eodhdcode,
    rundate,
    openvalue     as open,
    highvalue     as high,
    lowvalue      as low,
    closevalue    as close,
    adjclosevalue as adjclose,
    volume,
    updatetime
from {{ source('core', 'tradingeodfact') }}
