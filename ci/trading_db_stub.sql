-- Stub of the trading database for CI: only the source tables/columns the dbt project reads, plus a few bars.
-- Company 1 = active, two weeks across a month boundary; company 2 = ended, with an impossible bar (must be ignored
-- by eod_recent_bars_consistent). Dates are relative to today so the "last 30 days" test window is exercised.
-- M5: two full sessions of company 1 (US) and company 3 (XETRA), generated in exchange local time (DST-proof).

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
    volume      bigint,
    source      text,
    updatetime  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (companyid, rundatetime)
);

-- Only so the analysis compare_legacy_intraday compiles against something real.
CREATE TABLE legacy.tradingintraday15minfact (companyid integer, rundatetime timestamp, openvalue numeric,
    highvalue numeric, lowvalue numeric, closevalue numeric, volume bigint);
CREATE TABLE legacy.tradingintraday1hfact (companyid integer, rundatetime timestamp, openvalue numeric,
    highvalue numeric, lowvalue numeric, closevalue numeric, volume bigint);

INSERT INTO core.companyref VALUES (1, 'AAA.US', NULL), (2, 'BBB.US', current_date - 1), (3, 'CCC.XETRA', NULL);

-- US 09:30-15:55 New York (78 bars), XETRA 09:00-17:30 Berlin (103 bars incl. the closing auction).
-- Prices vary per bar so open/close order matters; volume NULL on one XETRA bar.
INSERT INTO core.tradingm5fact
       (companyid, rundatetime, eodhdcode, openvalue, highvalue, lowvalue, closevalue, volume, source, updatetime)
SELECT x.companyid,
       ((d + x.sessionopen + n * interval '5 minutes') AT TIME ZONE x.timezone) AT TIME ZONE 'UTC',
       x.code, 100 + n, 101 + n + (n % 3), 99 + n - (n % 2), 100.5 + n, CASE WHEN x.companyid = 3 AND n = 7 THEN NULL ELSE 10 * n END,
       'CI', dd.loaded
FROM (VALUES (1, 'AAA.US', 'America/New_York', interval '9 hours 30 minutes', 78),
             (3, 'CCC.XETRA', 'Europe/Berlin', interval '9 hours', 103)) x (companyid, code, timezone, sessionopen, bars)
-- older day loaded a month earlier: outside the incremental lookback, so a run rebuilds it only if a bar changed
CROSS JOIN (VALUES (current_date - 3, TIMESTAMPTZ '2000-01-01 00:00:00+00'),
                   (current_date - 2, TIMESTAMPTZ '2000-02-01 00:00:00+00')) dd (d, loaded)
CROSS JOIN LATERAL generate_series(0, x.bars - 1) n;

-- An off-grid flat print between bars (EODHD delivers such): the m5 view must leave it out (m15_bar_size would fail).
INSERT INTO core.tradingm5fact
       (companyid, rundatetime, eodhdcode, openvalue, highvalue, lowvalue, closevalue, volume, source, updatetime)
SELECT companyid, rundatetime + interval '94 seconds', eodhdcode, 999, 999, 999, 999, 0, 'CI', updatetime
FROM core.tradingm5fact WHERE companyid = 1 ORDER BY rundatetime LIMIT 1;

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
