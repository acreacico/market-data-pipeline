-- A 15-minute bar holds at most 3 five-minute bars: more means a bucketing bug or off-grid M5 timestamps.
-- Recently rebuilt bars only (the table holds tens of millions of rows).
select companyid, rundatetime, m5bars
from {{ ref('m15') }}
where updatetime > now() - interval '3 days'
  and m5bars > 3
