-- update_tffact: recompute firstbar / lastbar / barcnt of the D1 row (timeframeid 24) for the batch companies.
-- lastattempt / lastsuccess belong to the daily bulk load and are only set when the row is new.
-- Returns (inserted,) per company.
-- Params: %(codes)s (text[])

INSERT INTO public.companytffact AS t
       (companyid, timeframeid, firstbar, lastbar, barcnt, lastattempt, lastsuccess)
SELECT
    c.companyid,
    24,
    s.firstbar,
    s.lastbar,
    s.barcnt,
    now(),
    now()
FROM public.companyref c
CROSS JOIN LATERAL (
    SELECT min(e.rundate)::timestamp AS firstbar, max(e.rundate)::timestamp AS lastbar, count(*) AS barcnt
    FROM public.tradingeodfact e
    WHERE e.companyid = c.companyid
) s
WHERE c.eodhdcode = ANY(%(codes)s)
  AND c.enddate IS NULL
  AND s.barcnt > 0
ON CONFLICT (companyid, timeframeid) DO UPDATE SET
    firstbar = EXCLUDED.firstbar,
    lastbar  = EXCLUDED.lastbar,
    barcnt   = EXCLUDED.barcnt
RETURNING (xmax = 0) AS inserted
