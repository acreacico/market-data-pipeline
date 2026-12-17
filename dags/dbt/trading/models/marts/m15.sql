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

{{ intraday_bars(ref('m5'), '15 minutes', session_aligned=false, count_expr='count(*)::int') }}
