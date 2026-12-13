{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ custom_schema_name or target.schema }}
{%- endmacro %}

{% macro json_text(column, field) -%}
    {%- if target.type == 'snowflake' -%}
        iff(is_null_value(get({{ column }}, '{{ field }}')), null,
            get({{ column }}, '{{ field }}')::varchar)
    {%- else -%}
        json_extract_string({{ column }}, '$.{{ field }}')
    {%- endif -%}
{%- endmacro %}

{% macro matches(value, pattern) -%}
    {%- if target.type == 'snowflake' -%}
        regexp_like({{ value }}, '{{ pattern }}')
    {%- else -%}
        regexp_full_match({{ value }}, '{{ pattern }}')
    {%- endif -%}
{%- endmacro %}

{% macro strict_date(value, format='YYYYMMDD') -%}
    case when {{ matches(value, '[0-9]{8}') }}
          and substr({{ value }}, {{ 1 if format == 'YYYYMMDD' else 5 }}, 4) <> '0000' then
        {%- if target.type == 'snowflake' %}
            try_to_date({{ value }}, '{{ format }}')
        {%- else %}
            cast(try_strptime({{ value }}, '{{ "%Y%m%d" if format == "YYYYMMDD" else "%m%d%Y" }}') as date)
        {%- endif %}
    end
{%- endmacro %}

{% macro trimmed(value) -%}
    nullif(regexp_replace({{ value }}, '^[[:space:]]+|[[:space:]]+$', ''
        {%- if target.type == 'duckdb' %}, 'g'{% endif %}), '')
{%- endmacro %}

{% macro codes(expressions) -%}
    {%- if target.type == 'snowflake' -%}
        array_construct_compact({{ expressions | join(', ') }})
    {%- else -%}
        list_filter([{{ expressions | join(', ') }}], x -> x is not null)
    {%- endif -%}
{%- endmacro %}

{% macro array_length(value) -%}
    {{ 'array_size' if target.type == 'snowflake' else 'len' }}({{ value }})
{%- endmacro %}

{% macro year_anniversary(value, years) -%}
    {%- if target.type == 'snowflake' -%}
        dateadd(year, {{ years }}, {{ value }})
    {%- else -%}
        ({{ value }} + ({{ years }}) * interval '1 year')
    {%- endif -%}
{%- endmacro %}

{% macro canonical_hash(fields, dates=[]) -%}
    {{ 'sha2' if target.type == 'snowflake' else 'sha256' }}(concat(
    {%- for field in fields %}
      {%- if field in dates %}
        {%- set value = "to_char(" ~ field ~ ", 'YYYY-MM-DD')" if target.type == 'snowflake'
                        else "strftime(" ~ field ~ ", '%Y-%m-%d')" %}
      {%- else %}
        {%- set value = 'cast(' ~ field ~ ' as varchar)' %}
      {%- endif %}
      case when {{ field }} is null then '-' else concat(
        cast(length({{ value }}) as varchar), ':', {{ value }}
      ) end{{ ',' if not loop.last }}
    {%- endfor %}
    ){% if target.type == 'snowflake' %}, 256{% endif %})
{%- endmacro %}

{% macro json_value(column, field) -%}
    {%- if target.type == 'snowflake' -%}
        get({{ column }}, '{{ field }}')
    {%- else -%}
        json_extract({{ column }}, '$.{{ field }}')
    {%- endif -%}
{%- endmacro %}

{% macro json_type(column) -%}
    {{ 'typeof' if target.type == 'snowflake' else 'json_type' }}({{ column }})
{%- endmacro %}

{% macro json_string(column, field) -%}
    case when {{ json_type(json_value(column, field)) }} = 'VARCHAR'
         then {{ trimmed(json_text(column, field)) }} end
{%- endmacro %}
