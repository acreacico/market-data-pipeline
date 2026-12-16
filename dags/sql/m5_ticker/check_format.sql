-- check_format: structure of the chunk's usable answers. One row per problem (none = OK):
--   error   -> element not an object, expected field missing, or wrong JSON type (nulls allowed)
--   warning -> unknown field (EODHD added something)
-- Params: %(codes)s, %(fromdates)s, %(todates)s (parallel arrays = the chunk's requests)

WITH
expected (key, kind) AS (
    VALUES ('timestamp', 'number'), ('gmtoffset', 'number'), ('datetime', 'string'),
           ('open', 'number'), ('high', 'number'), ('low', 'number'), ('close', 'number'), ('volume', 'number')
),
requests AS (
    SELECT * FROM unnest(%(codes)s::text[], %(fromdates)s::date[], %(todates)s::date[]) AS q(eodhdcode, fromdate, todate)
),
answers AS (
    SELECT DISTINCT ON (r.eodhdcode) r.eodhdcode, r.loadtime
    FROM requests q
    JOIN raw.m5ticker_response r USING (eodhdcode, fromdate, todate)
    WHERE r.httpstatus = 200 AND r.rowcnt > 0
    ORDER BY r.eodhdcode, r.loadtime DESC
),
elems AS MATERIALIZED (
    SELECT e
    FROM answers a
    JOIN raw.m5ticker_response r USING (eodhdcode, loadtime)
    CROSS JOIN LATERAL jsonb_array_elements(r.response) AS e
),
not_objects AS (
    SELECT count(*) AS n FROM elems WHERE jsonb_typeof(e) <> 'object'
),
per_key AS (
    SELECT x.key, x.kind,
           count(*) FILTER (WHERE NOT (el.e ? x.key)) AS missing,
           count(*) FILTER (WHERE (el.e ? x.key)
                              AND jsonb_typeof(el.e -> x.key) NOT IN ('null', x.kind)) AS wrong_type
    FROM expected x
    CROSS JOIN (SELECT e FROM elems WHERE jsonb_typeof(e) = 'object') el
    GROUP BY x.key, x.kind
),
unknown_keys AS (
    SELECT k AS key, count(*) AS n
    FROM elems el
    CROSS JOIN LATERAL jsonb_object_keys(el.e) AS k
    WHERE jsonb_typeof(el.e) = 'object'
      AND k NOT IN (SELECT key FROM expected)
    GROUP BY k
)
SELECT 'error' AS severity, '(element)' AS key, n || ' elements are not a JSON object' AS problem
FROM not_objects WHERE n > 0
UNION ALL
SELECT 'error', key, 'missing in ' || missing || ' elements'
FROM per_key WHERE missing > 0
UNION ALL
SELECT 'error', key, 'not a ' || kind || ' in ' || wrong_type || ' elements'
FROM per_key WHERE wrong_type > 0
UNION ALL
SELECT 'warning', key, 'new field, present in ' || n || ' elements'
FROM unknown_keys
ORDER BY 1, 2
