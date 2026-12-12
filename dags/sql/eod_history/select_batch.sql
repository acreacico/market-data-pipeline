-- select_batch: next companies whose full EOD history is still missing.
-- Active, tradingstartdate not set yet, and no failed/empty answer in the last 7 days (retried afterwards).
-- Newest companies first (highest companyid = most recently found by the bulk load).
-- Params: %(batch_size)s, %(retry_after)s (interval)

SELECT c.companyid, c.eodhdcode
FROM public.companyref c
WHERE c.enddate IS NULL
  AND c.tradingstartdate IS NULL
  AND NOT EXISTS (
        SELECT 1
        FROM raw.eodticker_response r
        WHERE r.eodhdcode = c.eodhdcode
          AND (r.httpstatus <> 200 OR r.rowcnt = 0)
          AND r.loadtime > now() - %(retry_after)s::interval
      )
ORDER BY c.companyid DESC
LIMIT %(batch_size)s
