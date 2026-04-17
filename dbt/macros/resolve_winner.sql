{% macro resolve_winner(rel_type, value_alias, source_alias=None, updated_at_alias=None) %}
/*
  Convenience macro for pivoting a single rel_type in a Gold model.
  Usage:
    {{ resolve_winner('HAS_EMAIL', 'email') }}
    {{ resolve_winner('HAS_EMAIL', 'email', source_alias='email_source', updated_at_alias='email_updated_at') }}
*/
    max(case when r.rel_type = '{{ rel_type }}' then r.attribute_value end) as {{ value_alias }}
    {%- if source_alias %}
    , max(case when r.rel_type = '{{ rel_type }}' then r.source_system   end) as {{ source_alias }}
    {%- endif %}
    {%- if updated_at_alias %}
    , max(case when r.rel_type = '{{ rel_type }}' then r.field_updated_at end) as {{ updated_at_alias }}
    {%- endif %}
{% endmacro %}
