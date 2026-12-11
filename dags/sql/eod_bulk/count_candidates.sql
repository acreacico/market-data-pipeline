-- count_candidates: unknown codes of the stored bulk answer that pass the new-company thresholds.
-- Same filters as new_companies.sql minus the symbol list, so the count normally equals the rows inserted.
-- Params: %(exchange)s, %(rundate)s, %(min_price)s, %(min_turnover)s

SELECT count(*)
FROM staging.eodbulk b
LEFT JOIN public.companyref c
  ON  c.eodhdcode = b.code || '.' || b.exchange           -- active or ended
WHERE b.exchange = %(exchange)s
  AND b.rundate  = %(rundate)s
  AND b.bardate  = b.rundate                               -- traded that day
  AND c.companyid IS NULL                                  -- not in companyref yet
  AND b.close >= %(min_price)s
  AND b.avgvol_50d * b.close >= %(min_turnover)s           -- avg daily turnover
