{{
  config(
    materialized = 'view',
    schema       = var('graph_schema'),
  )
}}

/*
  resolved_attributes
  ────────────────────
  One row per (source_node_id, rel_type) — the winning current edge.

  Resolution order:
    1. Most recent field-level updated_at
    2. Highest confidence (ML-derived attributes rank below deterministic ones)
    3. Lowest source_priority rank (configured in config.source_priority)
*/

with current_edges as (

    select
        r.source_node_id,
        r.target_node_id,
        r.rel_type,
        r.updated_at,
        r.confidence,
        r.source_system,
        coalesce(sp.priority, 999) as source_priority

    from {{ var('catalog') }}.{{ var('graph_schema') }}.relationships r
    left join {{ var('catalog') }}.{{ var('config_schema') }}.source_priority sp
        on r.source_system = sp.source_system
    where r.is_current = true

),

ranked as (

    select
        *,
        row_number() over (
            partition by source_node_id, rel_type
            order by
                updated_at      desc nulls last,
                confidence      desc,
                source_priority asc  nulls last
        ) as rn

    from current_edges

),

winners as (

    select
        r.source_node_id,
        r.rel_type,
        n.value          as attribute_value,
        r.source_system,
        r.updated_at     as field_updated_at,
        r.confidence

    from ranked r
    inner join {{ var('catalog') }}.{{ var('graph_schema') }}.nodes n
        on r.target_node_id = n.node_id
    where r.rn = 1
      and n.value is not null

)

select * from winners
