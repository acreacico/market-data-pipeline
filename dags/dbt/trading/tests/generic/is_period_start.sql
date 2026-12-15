{# Fails on dates that are not the first day of their period ('week' = Monday, 'month' = 1st). #}
{% test is_period_start(model, column_name, period) %}
select {{ column_name }}
from {{ model }}
where {{ column_name }} <> date_trunc('{{ period }}', {{ column_name }}::timestamp)::date
{% endtest %}
