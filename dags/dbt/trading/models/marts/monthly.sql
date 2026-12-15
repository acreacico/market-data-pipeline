{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['companyid', 'rundate'],
    on_schema_change='fail',
    indexes=[
        {'columns': ['companyid', 'rundate'], 'unique': True},
        {'columns': ['updatetime']},
    ],
) }}

{{ ohlc_bars('month') }}
