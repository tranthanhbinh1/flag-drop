{% macro partition_window(column) -%}
    {%- if var("min_date", none) is not none -%}
        {{ column }} >= date '{{ var("min_date") }}'
        and {{ column }} < date '{{ var("max_date") }}'
    {%- else -%} true
    {%- endif -%}
{%- endmacro %}

{#
  Write options for a monthly-partitioned external model: one Parquet file per month under
  <model>/<column>=YYYY-MM-01/data0.parquet. OVERWRITE_OR_IGNORE replaces the months being written and
  leaves every other month's file alone, so rerunning one month is exact and idempotent.
#}
{% macro monthly_partition_options(column) -%}
    {{
        return(
            {
                "partition_by": column,
                "overwrite_or_ignore": "true",
                "filename_pattern": "'data'",
            }
        )
    }}
{%- endmacro %}
