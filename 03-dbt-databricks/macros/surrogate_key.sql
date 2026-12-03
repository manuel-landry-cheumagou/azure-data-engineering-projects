{#-
  surrogate_key: one stable key per business key, so dimensions survive
  source reloads and re-runs.
  md5 over the pipe-joined, string-cast columns. NULLs are coalesced
  to an empty string so a NULL key still hashes deterministically
  instead of making the whole key NULL.
  Usage: {{ surrogate_key(['product_id']) }}
         {{ surrogate_key(['customer_id']) }}
-#}
{% macro surrogate_key(columns) -%}
md5(concat_ws('|', {% for column in columns %}coalesce(cast({{ column }} as string), ''){{ ', ' if not loop.last }}{% endfor %}))
{%- endmacro %}
