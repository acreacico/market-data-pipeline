{#
  Aggregates daily bars (ref eod) into bars of `period` ('week' = Monday-Sunday, 'month'), keyed by the period's
  first calendar day (rundate). open = first non-NULL open, close/adjclose = last non-NULL value.

  Incremental runs rebuild only the company x period pairs with a daily bar changed since the newest updatetime
  already stored, minus var incremental_lookback: eod_history may still be committing (older now()) while dbt
  reads, and a full recompute of a few extra periods is cheap. Deleted daily bars are not detected (full refresh).
#}
{% macro ohlc_bars(period) %}

with
{% if is_incremental() %}
changed as (
    select distinct companyid, date_trunc('{{ period }}', rundate::timestamp)::date as periodstart
    from {{ ref('eod') }}
    where updatetime > (select max(updatetime) from {{ this }}) - interval '{{ var("incremental_lookback") }}'
),
{% endif %}
days as (
    select e.*, date_trunc('{{ period }}', e.rundate::timestamp)::date as periodstart
    from {{ ref('eod') }} e
    {% if is_incremental() %}
    join changed c
      on  c.companyid = e.companyid
      and e.rundate >= c.periodstart
      and e.rundate <  c.periodstart + interval '1 {{ period }}'
    {% endif %}
)
select
    companyid,
    periodstart                                                                  as rundate,
    (array_agg(eodhdcode order by rundate desc))[1]                              as eodhdcode,
    (array_agg(open     order by rundate)      filter (where open     is not null))[1] as open,
    max(high)                                                                    as high,
    min(low)                                                                     as low,
    (array_agg(close    order by rundate desc) filter (where close    is not null))[1] as close,
    (array_agg(adjclose order by rundate desc) filter (where adjclose is not null))[1] as adjclose,
    sum(volume)::bigint                                                          as volume,
    count(*)::int                                                                as tradingdays,
    max(updatetime)                                                              as updatetime
from days
group by companyid, periodstart

{% endmacro %}
