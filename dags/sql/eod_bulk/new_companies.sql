-- new_companies: insert the unknown codes of the stored bulk answer into companyref, complete and with
-- their final status. Details (venue, type, ISIN, currency) come from the latest symbol list.
--   endreason NULL                -> active
--   endreason 'rejected_type'     -> type not accepted (FUND, Preferred, Warrant, ...)
--   endreason 'rejected_exchange' -> venue not accepted (OTC, PINK, ...)
--   endreason 'rejected_currency' -> not quoted in the exchange's own currency
-- Rejected codes are stored (with enddate) so they are never looked up again. Codes below the thresholds or
-- not yet in the symbol list are not stored and are re-checked on the next run.
-- Params: %(exchange)s, %(rundate)s, %(min_price)s, %(min_turnover)s

INSERT INTO public.companyref (companyname, ticker, eodhdcode, exchangecode, countrycode, currency, companytype, isin, enddate, endreason)
WITH
w_accepted_exchanges (listexchange) AS (
    VALUES ('NYSE'), ('NYSE ARCA'), ('NASDAQ'), ('BATS'), ('XETRA'), ('PA')
),
w_accepted_types (type) AS (
    VALUES ('Common Stock'), ('ETF')
),
-- The symbol list's "Country" is the listing country (all US-listed tickers say USA, ADRs included),
-- so the country code follows the bulk exchange.
w_bulk_exchanges (exchange, countrycode, currency) AS (
    VALUES ('US', 'US', 'USD'), ('XETRA', 'EU', 'EUR'), ('PA', 'EU', 'EUR')
)
SELECT
    s.name                                   AS companyname,
    b.code                                   AS ticker,
    b.code || '.' || b.exchange              AS eodhdcode,
    s.listexchange                           AS exchangecode,      -- EODHD venue name
    be.countrycode,
    s.currency,
    s.type                                   AS companytype,
    s.isin,
    CASE WHEN wt.type IS NULL OR we.listexchange IS NULL OR s.currency IS DISTINCT FROM be.currency
         THEN b.rundate END                  AS enddate,
    CASE WHEN wt.type IS NULL                          THEN 'rejected_type'
         WHEN we.listexchange IS NULL                  THEN 'rejected_exchange'
         WHEN s.currency IS DISTINCT FROM be.currency  THEN 'rejected_currency'
    END                                      AS endreason
FROM staging.eodbulk b
JOIN staging.symbollist s
  ON  s.exchange = b.exchange
  AND s.code     = b.code
  AND s.loaddate = (SELECT max(r.loaddate) FROM raw.symbollist_response r WHERE r.exchange = b.exchange)
JOIN w_bulk_exchanges be
  ON  be.exchange = b.exchange
LEFT JOIN w_accepted_exchanges we
  ON  we.listexchange = s.listexchange
LEFT JOIN w_accepted_types wt
  ON  wt.type = s.type
LEFT JOIN public.companyref c
  ON  c.eodhdcode = b.code || '.' || b.exchange           -- active or ended
WHERE b.exchange = %(exchange)s
  AND b.rundate  = %(rundate)s
  AND b.bardate  = b.rundate
  AND c.companyid IS NULL
  AND b.close >= %(min_price)s
  AND b.avgvol_50d * b.close >= %(min_turnover)s
RETURNING eodhdcode, exchangecode, companytype, endreason
