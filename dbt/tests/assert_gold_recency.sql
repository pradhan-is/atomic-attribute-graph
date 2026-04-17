/*
  Custom test: the Gold customer_profile table must have been refreshed
  within the last 4 hours. A failure means the pipeline has silently stalled.
*/

select 1
where (
    select max(profile_resolved_at)
    from {{ var('catalog') }}.{{ var('gold_schema') }}.customer_profile_v2
) < dateadd(hour, -4, current_timestamp())
