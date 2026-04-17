{{
  config(
    materialized = 'table',
    schema       = var('gold_schema'),
  )
}}

/*
  company_assets
  ───────────────
  Two-hop traversal: company → OWNS → asset.
  Demonstrates multi-entity graph queries over the same two Silver tables.

  Consumers: account-based marketing, licence management, renewal workflows.
*/

with company_nodes as (

    select
        node_id                    as company_id,
        properties['name']         as company_name,
        properties['industry']     as industry

    from {{ var('catalog') }}.{{ var('graph_schema') }}.nodes
    where node_type = 'company'

),

owns_edges as (

    select
        source_node_id as company_id,
        target_node_id as asset_id,
        updated_at     as asset_linked_at,
        source_system,
        confidence

    from {{ var('catalog') }}.{{ var('graph_schema') }}.relationships
    where rel_type  = 'OWNS'
      and is_current = true

),

asset_nodes as (

    select
        node_id                       as asset_id,
        properties['product']         as product,
        properties['license_type']    as license_type,
        properties['license_id']      as license_id,
        properties['contract_end']    as contract_end

    from {{ var('catalog') }}.{{ var('graph_schema') }}.nodes
    where node_type = 'asset'

)

select
    c.company_id,
    c.company_name,
    c.industry,
    a.asset_id,
    a.product,
    a.license_type,
    a.license_id,
    a.contract_end,
    e.asset_linked_at,
    e.source_system,
    e.confidence

from company_nodes c
inner join owns_edges  e on e.company_id = c.company_id
inner join asset_nodes a on a.asset_id   = e.asset_id
