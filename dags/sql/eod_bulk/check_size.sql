-- check_size: completeness of the stored bulk answer, measured on our active companies.
--   entries = entries in the answer (NULL = nothing stored)
--   active  = active companies of the exchange
--   covered = active companies with a bar dated rundate
-- Coverage = covered / active is used instead of the entry count: on a holiday EODHD still returns a small
-- answer dated the holiday (US Thanksgiving 2026: 4,018 mostly OTC entries, 1 of 2,876 tracked companies).
-- Params: %(exchange)s, %(rundate)s   (doubled percent sign = literal LIKE wildcard)

SELECT
    (SELECT r.rowcnt
     FROM raw.eodbulk_response r
     WHERE r.exchange = %(exchange)s
       AND r.rundate  = %(rundate)s)                                AS entries,
    (SELECT count(*)
     FROM public.companyref c
     WHERE c.enddate IS NULL
       AND c.eodhdcode LIKE '%%.' || %(exchange)s)                  AS active,
    (SELECT count(*)
     FROM staging.eodbulk b
     JOIN public.companyref c
       ON  c.eodhdcode = b.code || '.' || b.exchange
       AND c.enddate IS NULL
     WHERE b.exchange = %(exchange)s
       AND b.rundate  = %(rundate)s
       AND b.bardate  = b.rundate)                                  AS covered
