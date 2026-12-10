{#-
  rolling(func, col, n): rolling aggregate over the last n daily rows per ticker.
  Returns NULL until a full n-row window exists ("min periods" = n), so early rows never
  masquerade as a complete moving average.
-#}
{% macro rolling(func, col, n) -%}
case
    when count({{ col }}) over (
        partition by ticker order by price_date rows between {{ n - 1 }} preceding and current row
    ) = {{ n }}
    then {{ func }}({{ col }}) over (
        partition by ticker order by price_date rows between {{ n - 1 }} preceding and current row
    )
end
{%- endmacro %}

{#- Division that returns NULL instead of erroring on zero. -#}
{% macro safe_divide(numerator, denominator) -%}
    ({{ numerator }}) / nullif({{ denominator }}, 0)
{%- endmacro %}
