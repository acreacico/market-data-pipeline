{#
  Aggregates intraday bars of `parent` (columns of model m5) into bars of `bar_interval`, keyed by the bar's start
  (UTC, like M5). open = first bar's open, close = last bar's close, high/low = extremes, volume = sum,
  m5bars = `count_expr` (number of 5-minute bars inside), updatetime = newest updatetime of those bars.

  session_aligned = false: bars on the UTC clock grid (fine for 15 minutes: every session opens on a quarter hour).
  session_aligned = true: bars start at the exchange's session open in local time (US 09:30 New York, XETRA/PA
  09:00), so DST is handled and US hours run 09:30-10:30, ..., 15:30-16:00 like the usual charting convention.
  Exchanges not listed in exchange_sessions() fall back to the UTC grid.

  Incremental runs rebuild every bar of each company x UTC day with a bar changed since the newest updatetime already
  stored, minus var incremental_lookback (see ohlc_bars.sql). Day granularity is exact because no session crosses
  UTC midnight. Deleted bars are not detected (full refresh).
#}

{% macro exchange_sessions() %}
(values ('US',    'America/New_York', interval '9 hours 30 minutes'),
        ('INDX',  'America/New_York', interval '9 hours 30 minutes'),   -- the tracked indices are US ones
        ('XETRA', 'Europe/Berlin',    interval '9 hours'),
        ('PA',    'Europe/Paris',     interval '9 hours')) as s (suffix, timezone, sessionstart)
{% endmacro %}

{% macro intraday_bars(parent, bar_interval, session_aligned, count_expr) %}

{%- if session_aligned -%}
    {%- set barstart -%}
    (date_bin(interval '{{ bar_interval }}',
              (p.rundatetime at time zone 'UTC') at time zone coalesce(s.timezone, 'UTC'),
              timestamp '2000-01-01' + coalesce(s.sessionstart, interval '0'))
         at time zone coalesce(s.timezone, 'UTC')) at time zone 'UTC'
    {%- endset -%}
{%- else -%}
    {%- set barstart -%}
    date_bin(interval '{{ bar_interval }}', p.rundatetime, timestamp '2000-01-01')
    {%- endset -%}
{%- endif %}

with
{% if is_incremental() %}
changed as (
    select distinct companyid, rundatetime::date as day
    from {{ parent }}
    where updatetime > (select max(updatetime) from {{ this }}) - interval '{{ var("incremental_lookback") }}'
),
{% endif %}
bars as (
    select p.*, {{ barstart }} as barstart
    from {{ parent }} p
    {% if session_aligned %}
    left join {{ exchange_sessions() }}
      on s.suffix = split_part(p.eodhdcode, '.', 2)
    {% endif %}
    {% if is_incremental() %}
    join changed c
      on  c.companyid   = p.companyid
      and p.rundatetime >= c.day
      and p.rundatetime <  c.day + 1
    {% endif %}
)
select
    companyid,
    barstart                                          as rundatetime,
    (array_agg(eodhdcode order by rundatetime desc))[1] as eodhdcode,
    (array_agg(open      order by rundatetime))[1]      as open,
    max(high)                                         as high,
    min(low)                                          as low,
    (array_agg(close     order by rundatetime desc))[1] as close,
    sum(volume)::bigint                               as volume,
    {{ count_expr }}                                  as m5bars,
    max(updatetime)                                   as updatetime
from bars
group by companyid, barstart

{% endmacro %}
