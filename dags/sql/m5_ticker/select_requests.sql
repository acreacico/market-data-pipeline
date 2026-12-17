-- select_requests: the M5 work queue – at most one request (fromdate..todate, UTC days, <= 600 days) per active
-- company, decided only by the current state (companytffact M5 row, timeframeid 5):
--   no M5 yet              -> the last 600 days
--   last bar > 1 week old  -> the day after the last bar .. today (capped at 600 days)
--   history incomplete     -> up to 600 days before the first bar, not before the target day
--   otherwise              -> no row
-- Target day = first daily bar on/after greatest(start date, tradingstartdate): a real trading day, so holidays
-- and later listings end the backfill naturally. historystart set = EODHD has nothing older (update_tffact):
-- the backfill is done even if the target day was not reached.
-- A company whose last request (within retry_after) brought no usable bar is skipped (delisted, suspended).
-- Newest windows first. Returns (eodhdcode, fromdate, todate).
-- Params: %(start_date)s, %(retry_after)s (interval), %(max_requests)s

WITH companies AS (
    SELECT c.companyid,
           c.eodhdcode,
           t.firstbar::date AS firstday,
           t.lastbar,
           t.historystart,
           (SELECT min(e.rundate)
            FROM core.tradingeodfact e
            WHERE e.companyid = c.companyid
              AND e.rundate >= greatest(%(start_date)s::date, c.tradingstartdate)) AS targetday
    FROM core.companyref c
    LEFT JOIN core.companytffact t
      ON  t.companyid   = c.companyid
      AND t.timeframeid = 5
    WHERE c.enddate IS NULL
      -- last request failed: lastsuccess is set by the same statement as lastattempt only on success
      AND NOT coalesce(    t.lastattempt > now() - %(retry_after)s::interval
                       AND t.lastsuccess IS DISTINCT FROM t.lastattempt, false)
),
requests AS (
    SELECT companyid,
           eodhdcode,
           CASE
               WHEN firstday IS NULL                       THEN current_date - 599
               WHEN lastbar < current_date - 7             THEN lastbar::date + 1
               WHEN historystart IS NULL AND firstday > targetday THEN greatest(targetday, firstday - 600)
           END AS fromdate,
           CASE
               WHEN firstday IS NULL                       THEN current_date
               WHEN lastbar < current_date - 7             THEN least(current_date, lastbar::date + 600)
               WHEN historystart IS NULL AND firstday > targetday THEN firstday - 1
           END AS todate
    FROM companies
)
SELECT eodhdcode, fromdate, todate
FROM requests
WHERE fromdate IS NOT NULL
ORDER BY todate DESC, companyid DESC
LIMIT %(max_requests)s
