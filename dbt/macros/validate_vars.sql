{% macro validate_vars() %}

    {% if 1440 % var('bucket_minutes') != 0 %}
        {{ exceptions.raise_compiler_error(
            "bucket_minutes must divide 1440 (e.g. 1, 5, 10, 15, 30, 60). Got: " ~ var('bucket_minutes')
        ) }}
    {% endif %}

    {% if var('k_critical') <= var('k_attention') %}
        {{ exceptions.raise_compiler_error("k_critical must be greater than k_attention") }}
    {% endif %}

    {% set smoothing_methods = ['none', 'moving_average', 'gaussian', 'savgol', 'lowess'] %}
    {% if var('smoothing_method') not in smoothing_methods %}
        {{ exceptions.raise_compiler_error(
            "smoothing_method must be one of " ~ smoothing_methods | join(', ') ~ ". Got: " ~ var('smoothing_method')
        ) }}
    {% endif %}

    {% if var('smoothing_window') | int < 1 %}
        {{ exceptions.raise_compiler_error("smoothing_window must be at least 1") }}
    {% endif %}

    {% if var('lowess_frac') | float <= 0 or var('lowess_frac') | float >= 1 %}
        {{ exceptions.raise_compiler_error("lowess_frac must be between 0 and 1. Got: " ~ var('lowess_frac')) }}
    {% endif %}

    select 1

{% endmacro %}
