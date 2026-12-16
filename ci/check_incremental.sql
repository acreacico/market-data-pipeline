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
