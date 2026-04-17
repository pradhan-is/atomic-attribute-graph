/*
  Custom test: no (source_node_id, rel_type, source_system) combination
  should have more than one is_current=TRUE edge.

  A failure here means the SCD Type 2 MERGE has a bug — two edges are
  both marked current for the same source+field combination.
*/

select
    source_node_id,
    rel_type,
    source_system,
    count(*) as current_edge_count

from {{ var('catalog') }}.{{ var('graph_schema') }}.relationships
where is_current = true
group by
    source_node_id,
    rel_type,
    source_system
having count(*) > 1
