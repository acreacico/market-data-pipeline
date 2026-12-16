-- update_tffact: companytffact M5 row (timeframeid 5) of every company in the chunk.
-- firstbar / lastbar / barcnt recomputed from tradingm5fact (NULL / 0 while a company has no bars);
-- lastattempt = now for every request, lastsuccess = now only for usable answers.
-- Returns (inserted,) per company.
-- Params: %(codes)s (text[]), %(usable)s (boolean[], parallel)

INSERT INTO core.companytffact AS t
       (companyid, timeframeid, firstbar, lastbar, barcnt, lastattempt, lastsuccess)
SELECT
    c.companyid,
    5,
    s.firstbar,
    s.lastbar,
    s.barcnt,
    now(),
    CASE WHEN q.usable THEN now() END
FROM unnest(%(codes)s::text[], %(usable)s::boolean[]) AS q(eodhdcode, usable)
JOIN core.companyref c
  ON  c.eodhdcode = q.eodhdcode
  AND c.enddate IS NULL
CROSS JOIN LATERAL (
    SELECT min(m.rundatetime) AS firstbar, max(m.rundatetime) AS lastbar, count(*) AS barcnt
    FROM core.tradingm5fact m
    WHERE m.companyid = c.companyid
) s
ON CONFLICT (companyid, timeframeid) DO UPDATE SET
    firstbar    = EXCLUDED.firstbar,
    lastbar     = EXCLUDED.lastbar,
    barcnt      = EXCLUDED.barcnt,
    lastattempt = EXCLUDED.lastattempt,
    lastsuccess = coalesce(EXCLUDED.lastsuccess, t.lastsuccess)
RETURNING (xmax = 0) AS inserted
