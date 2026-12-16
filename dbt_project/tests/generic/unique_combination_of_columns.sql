{#- Versi ringkas dari dbt_utils.unique_combination_of_columns, supaya proyek ini
    tidak butuh `dbt deps` (bisa jalan offline). -#}
{% test unique_combination_of_columns(model, combination_of_columns) %}
select {{ combination_of_columns | join(', ') }}, count(*) as n
from {{ model }}
group by {{ combination_of_columns | join(', ') }}
having count(*) > 1
{% endtest %}
