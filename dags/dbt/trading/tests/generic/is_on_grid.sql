{# Fails on timestamps off the grid of `step_minutes` (whole minutes, minute divisible by step_minutes). #}
{% test is_on_grid(model, column_name, step_minutes) %}
select {{ column_name }}
from {{ model }}
where extract(second from {{ column_name }}) <> 0
   or extract(minute from {{ column_name }})::int % {{ step_minutes }} <> 0
{% endtest %}
