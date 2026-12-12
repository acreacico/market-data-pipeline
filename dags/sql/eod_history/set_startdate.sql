-- set_startdate: companyref.tradingstartdate = first bar of the full EODHD history (also before the storage
-- start date). Marks the company as done for eod_history; set it back to NULL to force a reload.
-- Returns (eodhdcode, tradingstartdate) per updated company.
-- Params: %(codes)s (text[])

WITH answers AS (
    SELECT DISTINCT ON (r.eodhdcode) r.eodhdcode, r.loadtime
    FROM raw.eodticker_response r
    WHERE r.eodhdcode = ANY(%(codes)s) AND r.httpstatus = 200 AND r.rowcnt > 0
    ORDER BY r.eodhdcode, r.loadtime DESC
),
firstbar AS (
    SELECT a.eodhdcode, min(b.bardate) AS startdate
    FROM answers a
    JOIN staging.eodticker b
      ON  b.eodhdcode = a.eodhdcode
      AND b.loadtime  = a.loadtime
    GROUP BY a.eodhdcode
)
UPDATE public.companyref c
SET    tradingstartdate = f.startdate
FROM   firstbar f
WHERE  c.eodhdcode = f.eodhdcode
  AND  c.enddate IS NULL
RETURNING c.eodhdcode, c.tradingstartdate
