-- =============================================================================
-- AAG Monitoring Queries
-- Add these to a Databricks SQL Dashboard and schedule every 30 minutes.
-- Alert on STALE sources or conflict spikes.
-- =============================================================================

-- ---------------------------------------------------------------------------
-- 1. Source Freshness
-- Flags source systems that have gone silent beyond their expected window.
-- ---------------------------------------------------------------------------
select
    source_system,
    max(updated_at)                                  as last_event_at,
    datediff('hour', max(updated_at), now())         as hours_since_last_event,
    case
        when datediff('hour', max(updated_at), now()) > 4  then 'STALE'
        when datediff('hour', max(updated_at), now()) > 2  then 'WARNING'
        else 'OK'
    end                                              as status
from :catalog.graph.relationships
group by source_system
order by hours_since_last_event desc;


-- ---------------------------------------------------------------------------
-- 2. Resolution Conflict Detection
-- Surfaces attributes where multiple current sources disagree on the value.
-- A spike here typically precedes a visible customer experience problem.
-- ---------------------------------------------------------------------------
select
    source_node_id,
    rel_type,
    count(distinct target_node_id)           as distinct_values,
    count(distinct source_system)            as competing_sources,
    collect_list(source_system)              as sources,
    max(updated_at)                          as latest_event_at
from :catalog.graph.relationships
where is_current = true
group by source_node_id, rel_type
having count(distinct target_node_id) > 1
order by distinct_values desc, latest_event_at desc
limit 200;


-- ---------------------------------------------------------------------------
-- 3. Node Deduplication Health
-- Verify that checksum-based deduplication is working.
-- Any row here means two nodes exist for the same (type, value) — data bug.
-- ---------------------------------------------------------------------------
select
    node_type,
    checksum,
    count(*) as node_count
from :catalog.graph.nodes
where checksum is not null
group by node_type, checksum
having count(*) > 1;


-- ---------------------------------------------------------------------------
-- 4. Gold Profile Completeness
-- What percentage of customers have each key attribute resolved?
-- ---------------------------------------------------------------------------
select
    count(*)                                                         as total_customers,
    round(100.0 * count(email)         / count(*), 1)               as pct_with_email,
    round(100.0 * count(phone)         / count(*), 1)               as pct_with_phone,
    round(100.0 * count(city)          / count(*), 1)               as pct_with_city,
    round(100.0 * count(email_consent) / count(*), 1)               as pct_with_consent,
    max(profile_resolved_at)                                         as last_resolved_at
from :catalog.gold.customer_profile_v2;
