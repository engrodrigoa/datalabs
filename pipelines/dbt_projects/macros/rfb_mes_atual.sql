{# The landing keeps every reference month loaded; the gold is the snapshot of the latest one.
   Without this filter a second month duplicates every key and the unique indexes of the gold fail. #}
{% macro rfb_mes_atual(tabela) -%}
referencia_mes = (SELECT MAX(referencia_mes) FROM {{ source('rfb', tabela) }})
{%- endmacro %}
