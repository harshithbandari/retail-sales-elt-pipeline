{% macro payload_field(field) %}
{% if target.type == 'duckdb' %}
json_extract_string(payload, '$.{{ field }}')
{% else %}
payload:{{ field }}
{% endif %}
{% endmacro %}

{% macro latest_timestamp(a, b) %}
{% if target.type == 'duckdb' %}
greatest({{ a }}, {{ b }})
{% else %}
greatest_ignore_nulls({{ a }}, {{ b }})
{% endif %}
{% endmacro %}
