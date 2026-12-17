-- An hourly bar holds at most 12 five-minute bars: more means a session-alignment / time zone bug.
-- Recently rebuilt bars only (the table holds tens of millions of rows).
select companyid, rundatetime, m5bars
from {{ ref('h1') }}
where updatetime > now() - interval '3 days'
  and m5bars > 12
