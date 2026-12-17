-- update_tffact: companytffact M5 row (timeframeid 5) of every company in the chunk.
-- firstbar / lastbar / barcnt recomputed from tradingm5fact (NULL / 0 while a company has no bars);
-- lastattempt = now for every request; lastsuccess = now for a usable answer and for a history end.
-- History end: a backfill request (window before the current first bar) answered HTTP 200 without one usable bar
-- -> EODHD has nothing older: historystart = the first bar's day, and select_requests stops the backfill.
-- Set historystart back to NULL to resume the backfill of a company.
-- Returns (eodhdcode, inserted, historyend) per company (RETURNING old/new: PostgreSQL 18).
-- Params: %(codes)s (text[]), %(todates)s (date[]), %(answered)s (boolean[]: HTTP 200), %(usable)s (boolean[]),
--         all parallel

WITH requests AS (
    SELECT q.eodhdcode, q.todate, q.answered, q.usable, c.companyid,
           q.answered AND NOT q.usable AND q.todate < prev.firstbar::date AS historyend,
           prev.firstbar::date AS oldfirstday
    FROM unnest(%(codes)s::text[], %(todates)s::date[], %(answered)s::boolean[], %(usable)s::boolean[])
         AS q(eodhdcode, todate, answered, usable)
    JOIN core.companyref c
      ON  c.eodhdcode = q.eodhdcode
      AND c.enddate IS NULL
    LEFT JOIN core.companytffact prev
      ON  prev.companyid   = c.companyid
      AND prev.timeframeid = 5
)
INSERT INTO core.companytffact AS t
       (companyid, timeframeid, firstbar, lastbar, barcnt, lastattempt, lastsuccess, historystart)
SELECT
    q.companyid,
    5,
    s.firstbar,
    s.lastbar,
    s.barcnt,
    now(),
    CASE WHEN q.usable OR q.historyend THEN now() END,
    CASE WHEN q.historyend THEN q.oldfirstday END
FROM requests q
CROSS JOIN LATERAL (
    SELECT min(m.rundatetime) AS firstbar, max(m.rundatetime) AS lastbar, count(*) AS barcnt
    FROM core.tradingm5fact m
    WHERE m.companyid = q.companyid
) s
ON CONFLICT (companyid, timeframeid) DO UPDATE SET
    firstbar     = EXCLUDED.firstbar,
    lastbar      = EXCLUDED.lastbar,
    barcnt       = EXCLUDED.barcnt,
    lastattempt  = EXCLUDED.lastattempt,
    lastsuccess  = coalesce(EXCLUDED.lastsuccess, t.lastsuccess),
    historystart = coalesce(EXCLUDED.historystart, t.historystart)
RETURNING (SELECT c.eodhdcode FROM core.companyref c WHERE c.companyid = new.companyid) AS eodhdcode,
          old.companyid IS NULL AS inserted,
          new.historystart IS DISTINCT FROM old.historystart AS historyend
