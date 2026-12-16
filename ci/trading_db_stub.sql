-- Stub of the trading database for CI: only the source tables/columns the dbt project reads, plus a few bars.
-- Company 1 = active, two weeks across a month boundary; company 2 = ended, with an impossible bar (must be ignored
-- by eod_recent_bars_consistent). Dates are relative to today so the "last 30 days" test window is exercised.

CREATE SCHEMA core;
CREATE SCHEMA legacy;

CREATE TABLE core.companyref (
    companyid integer PRIMARY KEY,
    eodhdcode text NOT NULL,
    enddate   date
);

CREATE TABLE core.tradingeodfact (
    companyid     integer NOT NULL,
    rundate       date    NOT NULL,
    eodhdcode     text,
    openvalue     numeric(12,2),
    highvalue     numeric(12,2),
    lowvalue      numeric(12,2),
    closevalue    numeric(12,2),
    adjclosevalue numeric(12,2),
    volume        bigint  NOT NULL,
    source        text,
    updatetime    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (companyid, rundate)
);

CREATE TABLE core.tradingm5fact (
    companyid   integer   NOT NULL,
    rundatetime timestamp NOT NULL,
    eodhdcode   text      NOT NULL,
    openvalue   numeric(12,2) NOT NULL,
    highvalue   numeric(12,2) NOT NULL,
    lowvalue    numeric(12,2) NOT NULL,
    closevalue  numeric(12,2) NOT NULL,
    volume      bigint    NOT NULL,
    source      text
);

CREATE TABLE legacy.tradingweeklyfact (companyid integer, yearweek date, openvalue numeric, highvalue numeric,
    lowvalue numeric, closevalue numeric, volume bigint, tradingdayscnt integer);
CREATE TABLE legacy.tradingmonthlyfact (companyid integer, yearmonth date, openvalue numeric, highvalue numeric,
    lowvalue numeric, closevalue numeric, volume bigint, tradingdayscnt integer);

INSERT INTO core.companyref VALUES (1, 'AAA.US', NULL), (2, 'BBB.US', current_date - 1);

-- 10 weekdays ending yesterday; NULL open on the first day (open must come from the next day with an open).
INSERT INTO core.tradingeodfact
       (companyid, rundate, eodhdcode, openvalue, highvalue, lowvalue, closevalue, adjclosevalue, volume, source, updatetime)
SELECT 1, d::date, 'AAA.US',
       CASE WHEN n = 1 THEN NULL ELSE 100 + n END, 110 + n, 90 + n, 100 + n, 100 + n, 1000 * n, 'CI',
       TIMESTAMPTZ '2000-01-01 00:00:00+00'
FROM (SELECT d, row_number() OVER (ORDER BY d) AS n
      FROM generate_series(current_date - 16, current_date - 1, interval '1 day') AS d
      WHERE extract(isodow FROM d) < 6) s;

INSERT INTO core.tradingeodfact
       (companyid, rundate, eodhdcode, openvalue, highvalue, lowvalue, closevalue, adjclosevalue, volume, source, updatetime)
VALUES (2, current_date - 2, 'BBB.US', 50, 40, 45, 60, 60, 500, 'CI', TIMESTAMPTZ '2000-01-01 00:00:00+00');
