-- check_format: structure of the stored bulk answer. One row per problem (none = OK):
--   error   -> element not an object, expected field missing, or wrong JSON type (nulls allowed)
--   warning -> unknown field (EODHD added something)
-- Params: %(exchange)s, %(rundate)s

WITH
expected (key, kind) AS (
    VALUES ('code', 'string'), ('name', 'string'), ('type', 'string'), ('exchange_short_name', 'string'),
           ('date', 'date'),
           ('open', 'number'), ('high', 'number'), ('low', 'number'), ('close', 'number'),
           ('adjusted_close', 'number'), ('volume', 'number'),
           ('MarketCapitalization', 'number'), ('Beta', 'number'),
           ('ema_50d', 'number'), ('ema_200d', 'number'), ('hi_250d', 'number'), ('lo_250d', 'number'),
           ('avgvol_14d', 'number'), ('avgvol_50d', 'number'), ('avgvol_200d', 'number')
),
-- unpacked once, read by several checks below
elems AS MATERIALIZED (
    SELECT e
    FROM raw.eodbulk_response r
    CROSS JOIN LATERAL jsonb_array_elements(r.response) AS e
    WHERE r.exchange = %(exchange)s AND r.rundate = %(rundate)s
),
not_objects AS (
    SELECT count(*) AS n FROM elems WHERE jsonb_typeof(e) <> 'object'
),
per_key AS (
    SELECT x.key, x.kind,
           count(*) FILTER (WHERE NOT (el.e ? x.key)) AS missing,
           count(*) FILTER (WHERE (el.e ? x.key)
                              AND jsonb_typeof(el.e -> x.key) <> 'null'
                              AND NOT CASE x.kind
                                        WHEN 'number' THEN jsonb_typeof(el.e -> x.key) = 'number'
                                        WHEN 'string' THEN jsonb_typeof(el.e -> x.key) = 'string'
                                        WHEN 'date'   THEN jsonb_typeof(el.e -> x.key) = 'string'
                                                       AND (el.e ->> x.key) ~ '^\d{4}-\d{2}-\d{2}$'
                                      END) AS wrong_type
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
ORDER BY 1, 2;
