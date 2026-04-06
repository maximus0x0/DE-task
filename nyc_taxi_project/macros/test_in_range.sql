/*
    Custom generic test: in_range
    Asserts that a column's values fall within a configurable min/max range.

    Usage in schema.yml:
      tests:
        - in_range:
            min_value: 1
            max_value: 180
*/

{% test in_range(model, column_name, min_value, max_value) %}

select
    {{ column_name }}
from {{ model }}
where
    {{ column_name }} < {{ min_value }}
    or {{ column_name }} > {{ max_value }}

{% endtest %}
