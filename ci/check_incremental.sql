-- After a change to one daily bar and an incremental run: weekly/monthly must equal a fresh aggregation of eod.
-- Raises (psql exits non-zero with ON_ERROR_STOP) on any difference.
DO $$
DECLARE
    diffs int;
BEGIN
    FOR p IN 1..2 LOOP
        EXECUTE format($q$
            WITH fresh AS (
                SELECT companyid, date_trunc(%1$L, rundate::timestamp)::date AS rundate,
                       (array_agg(open ORDER BY rundate) FILTER (WHERE open IS NOT NULL))[1] AS open,
                       max(high) AS high, min(low) AS low,
                       (array_agg(close ORDER BY rundate DESC) FILTER (WHERE close IS NOT NULL))[1] AS close,
                       sum(volume)::bigint AS volume, count(*)::int AS tradingdays
                FROM ci.eod GROUP BY 1, 2
            ),
            built AS (SELECT companyid, rundate, open, high, low, close, volume, tradingdays FROM ci.%2$I)
            SELECT count(*) FROM ((TABLE fresh EXCEPT TABLE built) UNION ALL (TABLE built EXCEPT TABLE fresh)) d
        $q$, CASE p WHEN 1 THEN 'week' ELSE 'month' END, CASE p WHEN 1 THEN 'weekly' ELSE 'monthly' END)
        INTO diffs;
        IF diffs > 0 THEN
            RAISE EXCEPTION '% differs from a fresh aggregation in % rows',
                CASE p WHEN 1 THEN 'weekly' ELSE 'monthly' END, diffs;
        END IF;
    END LOOP;
    RAISE NOTICE 'incremental weekly/monthly = fresh aggregation';
END $$;

-- After a change to one 5-minute bar and an incremental run: m15/h1 must equal a fresh aggregation of m5, the hourly
-- one computed here independently (session-aligned in local time), and hold the expected number of bars.
DO $$
DECLARE
    diffs int;
    n15 int;
    n1h int;
BEGIN
    WITH m5 AS (
        SELECT m.*, CASE split_part(m.eodhdcode, '.', 2) WHEN 'US' THEN 'America/New_York' ELSE 'Europe/Berlin' END AS tz,
               CASE split_part(m.eodhdcode, '.', 2) WHEN 'US' THEN interval '30 minutes' ELSE interval '0' END AS shift
        FROM ci.m5 m
    ),
    keyed AS (
        SELECT '15m' AS tf, date_trunc('hour', rundatetime)
                            + floor(extract(minute FROM rundatetime) / 15) * interval '15 minutes' AS bar, m5.*
        FROM m5
        UNION ALL
        SELECT '1h', ((date_trunc('hour', ((rundatetime AT TIME ZONE 'UTC') AT TIME ZONE tz) - shift) + shift)
                      AT TIME ZONE tz) AT TIME ZONE 'UTC', m5.*
        FROM m5
    ),
    fresh AS (
        SELECT tf, companyid, bar AS rundatetime,
               (array_agg(open ORDER BY rundatetime))[1] AS open, max(high) AS high, min(low) AS low,
               (array_agg(close ORDER BY rundatetime DESC))[1] AS close, sum(volume)::bigint AS volume,
               count(*)::int AS m5bars
        FROM keyed GROUP BY 1, 2, 3
    ),
    built AS (
        SELECT '15m' AS tf, companyid, rundatetime, open, high, low, close, volume, m5bars FROM ci.m15
        UNION ALL
        SELECT '1h', companyid, rundatetime, open, high, low, close, volume, m5bars FROM ci.h1
    )
    SELECT count(*) INTO diffs
    FROM ((TABLE fresh EXCEPT TABLE built) UNION ALL (TABLE built EXCEPT TABLE fresh)) d;
    IF diffs > 0 THEN
        RAISE EXCEPTION 'm15/h1 differ from a fresh aggregation in % rows', diffs;
    END IF;

    -- per session: US 26 quarters + 7 hours (last one 15:30-16:00); XETRA 35 quarters (17:30 alone) + 9 hours
    SELECT count(*) INTO n15 FROM ci.m15;
    SELECT count(*) INTO n1h FROM ci.h1;
    IF n15 <> 2 * (26 + 35) OR n1h <> 2 * (7 + 9) THEN
        RAISE EXCEPTION 'unexpected bar counts: m15 % (expected %), h1 % (expected %)', n15, 2 * (26 + 35), n1h, 2 * (7 + 9);
    END IF;
    RAISE NOTICE 'incremental m15/h1 = fresh aggregation, bar counts as expected';
END $$;
