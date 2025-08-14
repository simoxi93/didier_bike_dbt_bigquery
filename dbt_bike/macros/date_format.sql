{% test date_format(model, column_name, pattern) %}
    select *
    from {{model}}
    where not regexp_contains(cast({{column_name}} as string), r'{{ pattern}}')
{% endtest %}