{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['companyid', 'rundatetime'],
    on_schema_change='fail',
    tags=['intraday'],
    indexes=[
        {'columns': ['companyid', 'rundatetime'], 'unique': True},
        {'columns': ['updatetime']},
    ],
) }}

-- From m15 (a third of the rows of m5): every session opens on a quarter hour, so each hour is whole quarters.
{{ intraday_bars(ref('m15'), '1 hour', session_aligned=true, count_expr='sum(m5bars)::int') }}
