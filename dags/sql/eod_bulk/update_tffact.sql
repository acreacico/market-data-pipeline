-- update_tffact: refresh the D1 row (timeframeid 24) in companytffact for every active company of the exchange.
--   lastattempt                 = now() for all of them
--   lastsuccess                 = now() only if the company has a bar for rundate (else kept)
--   firstbar / lastbar / barcnt = recomputed from tradingeodfact (idempotent, PK index only)
-- Missing rows (new companies) are inserted. Returns (inserted, success) per company.
-- Params: %(exchange)s, %(rundate)s   (doubled percent sign = literal LIKE wildcard)

INSERT INTO public.companytffact AS t
       (companyid, timeframeid, firstbar, lastbar, barcnt, lastattempt, lastsuccess)
SELECT
    c.companyid,
    24,
    s.firstbar,
    s.lastbar,
    s.barcnt,
    now(),
    CASE WHEN d.companyid IS NOT NULL THEN now() END
FROM public.companyref c
CROSS JOIN LATERAL (
    SELECT min(e.rundate)::timestamp AS firstbar, max(e.rundate)::timestamp AS lastbar, count(*) AS barcnt
    FROM public.tradingeodfact e
    WHERE e.companyid = c.companyid
) s
LEFT JOIN public.tradingeodfact d
  ON  d.companyid = c.companyid
  AND d.rundate   = %(rundate)s
WHERE c.enddate IS NULL
  AND c.eodhdcode LIKE '%%.' || %(exchange)s
ON CONFLICT (companyid, timeframeid) DO UPDATE SET
    firstbar    = EXCLUDED.firstbar,
    lastbar     = EXCLUDED.lastbar,
    barcnt      = EXCLUDED.barcnt,
    lastattempt = EXCLUDED.lastattempt,
    lastsuccess = coalesce(EXCLUDED.lastsuccess, t.lastsuccess)
RETURNING (xmax = 0) AS inserted, coalesce(t.lastsuccess = now(), false) AS success
