-- load_m5: upsert the bars of the chunk's latest usable answers into tradingm5fact.
-- Cleaning (same rules as the migration):
--   prices rounded to 2 decimals; bars with a missing / <= 0 / absurd price after rounding are dropped
--   the session's closing bar is dropped when flat (O=H=L=C): a closing-auction print, not a 5-minute bar
--   (US 16:00 New York, XETRA 17:30 Berlin, PA 17:30 Paris; local time, so DST is handled)
--   only bars inside the requested window and from %(start_date)s on
-- volume may be NULL (XETRA, older years). Unchanged bars are not touched; updatetime marks real changes.
-- Returns one row per company with at least one clean bar: (eodhdcode, cleanbars, inserted, updated).
-- A company missing from the result had no usable bar: EODHD sometimes answers with placeholder bars
-- (all prices NULL, or ~0) for days before its real history starts.
-- Params: %(codes)s, %(fromdates)s, %(todates)s (parallel arrays), %(start_date)s

WITH
closing (suffix, timezone, closetime) AS (
    VALUES ('US', 'America/New_York', time '16:00'),
           ('INDX', 'America/New_York', time '16:00'),
           ('XETRA', 'Europe/Berlin', time '17:30'),
           ('PA', 'Europe/Paris', time '17:30')
),
requests AS (
    SELECT * FROM unnest(%(codes)s::text[], %(fromdates)s::date[], %(todates)s::date[]) AS q(eodhdcode, fromdate, todate)
),
answers AS (
    SELECT DISTINCT ON (r.eodhdcode) r.eodhdcode, r.fromdate, r.todate, r.loadtime
    FROM requests q
    JOIN raw.m5ticker_response r USING (eodhdcode, fromdate, todate)
    WHERE r.httpstatus = 200 AND r.rowcnt > 0
    ORDER BY r.eodhdcode, r.loadtime DESC
),
bars AS (
    SELECT c.companyid,
           b.bartime,
           c.eodhdcode,
           round(b.open, 2)  AS open,
           round(b.high, 2)  AS high,
           round(b.low, 2)   AS low,
           round(b.close, 2) AS close,
           round(b.volume)::bigint AS volume,
           x.timezone,
           x.closetime
    FROM answers a
    JOIN staging.m5ticker b
      ON  b.eodhdcode = a.eodhdcode
      AND b.loadtime  = a.loadtime
    JOIN core.companyref c
      ON  c.eodhdcode = a.eodhdcode
      AND c.enddate IS NULL
    LEFT JOIN closing x
      ON  x.suffix = split_part(c.eodhdcode, '.', 2)
    WHERE b.bartime >= a.fromdate
      AND b.bartime <  a.todate + 1
      AND b.bartime >= %(start_date)s::date
),
clean AS (
    SELECT *
    FROM bars
    WHERE num_nulls(open, high, low, close) = 0      -- least/greatest ignore NULLs
      AND least(open, high, low, close) > 0
      AND greatest(open, high, low, close) < 1e10
      AND NOT (    open = high AND high = low AND low = close
               AND coalesce(((bartime AT TIME ZONE 'UTC') AT TIME ZONE timezone)::time = closetime, false))
),
-- EODHD answers can repeat a timestamp (seen for indices: repeated close prints, a whole day twice); one bar per
-- key, the one with the most volume, else ON CONFLICT fails ("cannot affect row a second time").
unique_bars AS (
    SELECT DISTINCT ON (companyid, bartime) *
    FROM clean
    ORDER BY companyid, bartime, volume DESC NULLS LAST
),
upserted AS (
INSERT INTO core.tradingm5fact AS t
       (companyid, rundatetime, eodhdcode, openvalue, highvalue, lowvalue, closevalue, volume, source)
SELECT companyid, bartime, eodhdcode, open, high, low, close, volume, 'EODHD'
FROM unique_bars
ORDER BY companyid, bartime                             -- stable lock order
ON CONFLICT (companyid, rundatetime) DO UPDATE SET
    eodhdcode  = EXCLUDED.eodhdcode,
    openvalue  = EXCLUDED.openvalue,
    highvalue  = EXCLUDED.highvalue,
    lowvalue   = EXCLUDED.lowvalue,
    closevalue = EXCLUDED.closevalue,
    volume     = EXCLUDED.volume,
    source     = EXCLUDED.source,
    updatetime = now()
WHERE (t.eodhdcode, t.openvalue, t.highvalue, t.lowvalue, t.closevalue, t.volume, t.source)
      IS DISTINCT FROM
      (EXCLUDED.eodhdcode, EXCLUDED.openvalue, EXCLUDED.highvalue, EXCLUDED.lowvalue, EXCLUDED.closevalue,
       EXCLUDED.volume, EXCLUDED.source)
RETURNING t.companyid, t.rundatetime, (xmax = 0) AS inserted
)
SELECT b.eodhdcode,
       count(*)                                   AS cleanbars,
       count(*) FILTER (WHERE u.inserted)         AS inserted,
       count(*) FILTER (WHERE NOT u.inserted)     AS updated
FROM unique_bars b
LEFT JOIN upserted u
  ON  u.companyid   = b.companyid
  AND u.rundatetime = b.bartime
GROUP BY b.eodhdcode
