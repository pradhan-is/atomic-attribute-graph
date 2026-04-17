{{
  config(
    materialized = 'table',
    schema       = var('gold_schema'),
  )
}}

/*
  customer_profile v2
  ────────────────────
  Extends v1 with:
    - Source attribution columns (email_source, phone_source, ...)
    - Field-level updated_at for each attribute
    - extensions MAP for vendor-specific IDs (MACH ODM extensions namespace)

  This is the LATEST version. New columns are added here first.
  Breaking changes (removals, renames) require a v3.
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

    -- Core identity
    max(case when r.rel_type = 'HAS_EMAIL'         then r.attribute_value end) as email,
    max(case when r.rel_type = 'HAS_EMAIL'         then r.source_system   end) as email_source,
    max(case when r.rel_type = 'HAS_EMAIL'         then r.field_updated_at end) as email_updated_at,

    max(case when r.rel_type = 'HAS_FIRST_NAME'    then r.attribute_value end) as first_name,
    max(case when r.rel_type = 'HAS_FIRST_NAME'    then r.source_system   end) as first_name_source,

    max(case when r.rel_type = 'HAS_LAST_NAME'     then r.attribute_value end) as last_name,
    max(case when r.rel_type = 'HAS_LAST_NAME'     then r.source_system   end) as last_name_source,

    max(case when r.rel_type = 'HAS_PHONE'         then r.attribute_value end) as phone,
    max(case when r.rel_type = 'HAS_PHONE'         then r.source_system   end) as phone_source,
    max(case when r.rel_type = 'HAS_PHONE'         then r.field_updated_at end) as phone_updated_at,

    max(case when r.rel_type = 'HAS_MOBILE_PHONE'  then r.attribute_value end) as mobile_phone,
    max(case when r.rel_type = 'HAS_MOBILE_PHONE'  then r.source_system   end) as mobile_phone_source,

    -- Address
    max(case when r.rel_type = 'HAS_CITY'          then r.attribute_value end) as city,
    max(case when r.rel_type = 'HAS_CITY'          then r.source_system   end) as city_source,
    max(case when r.rel_type = 'HAS_POSTAL_CODE'   then r.attribute_value end) as postal_code,
    max(case when r.rel_type = 'HAS_COUNTRY'       then r.attribute_value end) as country,
    max(case when r.rel_type = 'HAS_COUNTRY'       then r.source_system   end) as country_source,
    max(case when r.rel_type = 'HAS_STREET'        then r.attribute_value end) as street,

    -- Consent
    max(case when r.rel_type = 'HAS_EMAIL_CONSENT' then r.attribute_value end) as email_consent,
    max(case when r.rel_type = 'HAS_EMAIL_CONSENT' then r.source_system   end) as email_consent_source,
    max(case when r.rel_type = 'HAS_EMAIL_CONSENT'
             then r.field_updated_at end)                                      as email_consent_updated_at,

    -- MACH ODM extensions namespace (vendor-specific IDs that don't belong in core)
    map(
        'sfdc_contact_id', max(case when r.source_system = 'salesforce'
                                    then r.source_node_id end),
        'sap_kunnr',       max(case when r.source_system = 'sap'
                                    then r.source_node_id end),
        'shopify_id',      max(case when r.source_system = 'shopify'
                                    then r.source_node_id end)
    )                                                                          as extensions,

    current_timestamp()                                                        as profile_resolved_at

from customer_nodes c
left join resolved r on r.source_node_id = c.customer_id
group by c.customer_id
