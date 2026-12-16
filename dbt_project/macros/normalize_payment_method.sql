{#- Payment gateway rekaan mengirim metode bayar dengan ejaan yang tidak seragam
    (QRIS/qris, VA/virtual_account, E-WALLET/ewallet). Ejaan baru yang belum dikenal
    jadi 'UNKNOWN' dan akan menggagalkan test accepted_values, supaya ketahuan. -#}
{% macro normalize_payment_method(column) -%}
    case upper(replace(replace(trim({{ column }}), '-', '_'), ' ', '_'))
        when 'QRIS' then 'QRIS'
        when 'VIRTUAL_ACCOUNT' then 'VIRTUAL_ACCOUNT'
        when 'VA' then 'VIRTUAL_ACCOUNT'
        when 'E_WALLET' then 'E_WALLET'
        when 'EWALLET' then 'E_WALLET'
        when 'COD' then 'COD'
        when 'CREDIT_CARD' then 'CREDIT_CARD'
        else 'UNKNOWN'
    end
{%- endmacro %}
