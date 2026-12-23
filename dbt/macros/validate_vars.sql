{% macro validate_vars() %}

    {% if 1440 % var('bucket_minutes') != 0 %}
        {{ exceptions.raise_compiler_error(
            "bucket_minutes must divide 1440 (e.g. 1, 5, 10, 15, 30, 60). Got: " ~ var('bucket_minutes')
        ) }}
    {% endif %}

    {% if var('k_critical') <= var('k_attention') %}
        {{ exceptions.raise_compiler_error("k_critical must be greater than k_attention") }}
    {% endif %}

    select 1

{% endmacro %}