-- load_eod: upsert the bars dated rundate of active companies into tradingeodfact.
-- Cleaning: prices rounded to 2 decimals; values that round to <= 0 or overflow numeric(12,2) become NULL
-- (row kept); volume rounded to bigint. Existing rows are only updated when a value changed, so re-runs are
-- no-ops apart from EODHD's own revisions. updatetime (default now() on insert) changes only with the data,
-- so incremental dbt models see exactly the new and revised bars.
-- Returns one row per inserted/updated bar: inserted = (xmax = 0).
-- Params: %(exchange)s, %(rundate)s

INSERT INTO core.tradingeodfact AS t
       (companyid, rundate, eodhdcode, openvalue, highvalue, lowvalue, closevalue, adjclosevalue, volume, source)
SELECT
    c.companyid,
    b.bardate,
    c.eodhdcode,
    CASE WHEN round(b.open, 2)           > 0 AND b.open           < 1e10 THEN round(b.open, 2)           END,
    CASE WHEN round(b.high, 2)           > 0 AND b.high           < 1e10 THEN round(b.high, 2)           END,
    CASE WHEN round(b.low, 2)            > 0 AND b.low            < 1e10 THEN round(b.low, 2)            END,
    CASE WHEN round(b.close, 2)          > 0 AND b.close          < 1e10 THEN round(b.close, 2)          END,
    CASE WHEN round(b.adjusted_close, 2) > 0 AND b.adjusted_close < 1e10 THEN round(b.adjusted_close, 2) END,
    round(b.volume)::bigint,
    'EODHD'
FROM staging.eodbulk b
JOIN core.companyref c
  ON  c.eodhdcode = b.code || '.' || b.exchange
  AND c.enddate IS NULL
WHERE b.exchange = %(exchange)s
  AND b.rundate  = %(rundate)s
  AND b.bardate  = b.rundate
ON CONFLICT (companyid, rundate) DO UPDATE SET
    eodhdcode     = EXCLUDED.eodhdcode,
    openvalue     = EXCLUDED.openvalue,
    highvalue     = EXCLUDED.highvalue,
    lowvalue      = EXCLUDED.lowvalue,
    closevalue    = EXCLUDED.closevalue,
    adjclosevalue = EXCLUDED.adjclosevalue,
    volume        = EXCLUDED.volume,
    source        = EXCLUDED.source,
    updatetime    = now()
WHERE (t.eodhdcode, t.openvalue, t.highvalue, t.lowvalue, t.closevalue, t.adjclosevalue, t.volume, t.source)
      IS DISTINCT FROM
      (EXCLUDED.eodhdcode, EXCLUDED.openvalue, EXCLUDED.highvalue, EXCLUDED.lowvalue, EXCLUDED.closevalue,
       EXCLUDED.adjclosevalue, EXCLUDED.volume, EXCLUDED.source)
RETURNING (xmax = 0) AS inserted
