{{
  config(
    materialized = 'table',
    schema       = var('gold_schema'),
  )
}}

/*
  customer_profile v1
  ────────────────────
  Flat customer profile pivoted from resolved_attributes.
  Scoped to entity nodes with node_type = 'customer'.

  v1 is the stable baseline schema. Consumers may pin to this version
  via dbt ref('customer_profile', version=1) while migrating to v2.

  Deprecation date: 2027-01-01
  Breaking changes → v2. Non-breaking column additions go here first.
*/

with customer_nodes as (

    select node_id as customer_id
    from {{ var('catalog') }}.{{ var('graph_schema') }}.nodes
    where node_type = 'customer'

),

resolved as (

    select *
    from {{ ref('resolved_attributes') }}

)

select
    c.customer_id,

    max(case when r.rel_type = 'HAS_EMAIL'         then r.attribute_value end) as email,
    max(case when r.rel_type = 'HAS_FIRST_NAME'    then r.attribute_value end) as first_name,
    max(case when r.rel_type = 'HAS_LAST_NAME'     then r.attribute_value end) as last_name,
    max(case when r.rel_type = 'HAS_PHONE'         then r.attribute_value end) as phone,
    max(case when r.rel_type = 'HAS_MOBILE_PHONE'  then r.attribute_value end) as mobile_phone,
    max(case when r.rel_type = 'HAS_CITY'          then r.attribute_value end) as city,
    max(case when r.rel_type = 'HAS_POSTAL_CODE'   then r.attribute_value end) as postal_code,
    max(case when r.rel_type = 'HAS_COUNTRY'       then r.attribute_value end) as country,
    max(case when r.rel_type = 'HAS_STREET'        then r.attribute_value end) as street,
    max(case when r.rel_type = 'HAS_EMAIL_CONSENT' then r.attribute_value end) as email_consent,

    max(case when r.rel_type = 'HAS_EMAIL_CONSENT'
             then r.field_updated_at end)                                      as email_consent_updated_at,

    current_timestamp()                                                        as profile_resolved_at

from customer_nodes c
left join resolved r on r.source_node_id = c.customer_id
group by c.customer_id
