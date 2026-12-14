-- load_history: upsert the bars from %(start_date)s on of the batch's latest usable answers into tradingeodfact.
-- Same cleaning and change detection as eod_bulk/load_eod.sql. A full history re-states adjusted_close as of
-- today, so existing rows mostly get adjclosevalue updates.
-- Returns one row per inserted/updated bar: inserted = (xmax = 0).
-- Params: %(codes)s (text[]), %(start_date)s

WITH answers AS (
    SELECT DISTINCT ON (r.eodhdcode) r.eodhdcode, r.loadtime
    FROM raw.eodticker_response r
    WHERE r.eodhdcode = ANY(%(codes)s) AND r.httpstatus = 200 AND r.rowcnt > 0
    ORDER BY r.eodhdcode, r.loadtime DESC
)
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
FROM answers a
JOIN staging.eodticker b
  ON  b.eodhdcode = a.eodhdcode
  AND b.loadtime  = a.loadtime
JOIN core.companyref c
  ON  c.eodhdcode = a.eodhdcode
  AND c.enddate IS NULL
WHERE b.bardate >= %(start_date)s
ORDER BY c.companyid, b.bardate     -- stable lock order (bulk loads may run at the same time)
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
