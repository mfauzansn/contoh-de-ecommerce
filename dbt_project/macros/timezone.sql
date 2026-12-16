{#- Semua timestamp di warehouse disimpan sebagai UTC tanpa zona (kolom *_utc).
    Tanggal bisnis (GMV harian, dsb.) dihitung dalam WIB. -#}

{% macro parse_iso_utc(column) -%}
    cast(replace({{ column }}, 'Z', '') as timestamp)
{%- endmacro %}

{% macro utc_to_wib(column) -%}
    ({{ column }} + interval {{ var('wib_offset_hours') }} hour)
{%- endmacro %}

{% macro wib_to_utc(column) -%}
    ({{ column }} - interval {{ var('wib_offset_hours') }} hour)
{%- endmacro %}
