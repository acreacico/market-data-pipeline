-- 2026-12-17: M5 backfill end marker + index for the incremental M15/H1 models.
-- Run as superuser inside the trading-db container (objects stay owned by trading_owner):
--   psql -U postgres -d trading -v ON_ERROR_STOP=1 -f 2026-12-17_m5_historystart.sql
-- Not wrapped in a transaction: CREATE INDEX CONCURRENTLY cannot run inside one. Every step is re-runnable.

SET ROLE trading_owner;

-- 1. Where EODHD's M5 history of a company ends (m5_ticker: update_tffact sets it, select_requests stops the
--    backfill). Instant: a nullable column without default rewrites nothing.
ALTER TABLE core.companytffact ADD COLUMN IF NOT EXISTS historystart date;
COMMENT ON COLUMN core.companytffact.historystart IS
    'Backfill done: oldest day the source delivers for this timeframe (set when a request for older bars brought '
    'no usable bar). NULL = backfill not finished; set back to NULL to resume it.';

-- 2. Companies whose backfill already ended before this change: a backfill answer (window before the first bar)
--    within the raw retention (7 days) that holds no usable bar (none with all four prices > 0 after rounding).
--    lastsuccess = lastattempt: that answer was a valid "nothing older", not a failure to retry after 7 days.
UPDATE core.companytffact t
SET    historystart = t.firstbar::date,
       lastsuccess  = t.lastattempt
FROM   core.companyref c
WHERE  c.companyid = t.companyid
  AND  c.enddate IS NULL
  AND  t.timeframeid = 5
  AND  t.historystart IS NULL
  AND  EXISTS (
         SELECT 1
         FROM raw.m5ticker_response r
         WHERE r.eodhdcode = c.eodhdcode
           AND r.httpstatus = 200
           AND r.todate < t.firstbar::date
           AND NOT EXISTS (
                 SELECT 1
                 FROM staging.m5ticker b
                 WHERE b.eodhdcode = r.eodhdcode
                   AND b.loadtime  = r.loadtime
                   AND b.bartime >= greatest(r.fromdate, date '2022-01-01')
                   AND b.bartime <  r.todate + 1
                   AND round(b.open, 2) > 0 AND round(b.high, 2) > 0
                   AND round(b.low, 2)  > 0 AND round(b.close, 2) > 0
               )
       );

-- 3. Incremental dbt model m15 finds changed M5 bars by updatetime. BRIN: ~1 MB instead of a ~7 GB B-tree on
--    the 258 M rows; works because bars are appended in load order (updatetime grows with the physical position).
CREATE INDEX CONCURRENTLY IF NOT EXISTS tradingm5fact_updatetime_brin
    ON core.tradingm5fact USING brin (updatetime);

RESET ROLE;
