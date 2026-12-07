create view [intermediate].[int_work_order_sla] as -- Description goes here
WITH work_orders AS (
    SELECT * FROM [wh_ops_analytics].[staging].[stg_work_orders]
),

events AS (
    SELECT * FROM [wh_ops_analytics].[staging].[stg_service_events]
),

event_agg AS (
    SELECT
        wo_id,
        MIN(CASE WHEN event_type = 'Dispatched' THEN event_timestamp END) AS dispatched_at,
        MIN(CASE WHEN event_type = 'OnSite' THEN event_timestamp END) AS on_site_at,
        MAX(CASE WHEN event_type = 'Resolved' THEN event_timestamp END) AS resolved_at,
        COUNT(*) AS total_events
    FROM events
    GROUP BY wo_id
)

SELECT
    wo.wo_id,
    wo.asset_id,
    wo.priority,
    wo.wo_type,
    wo.technician_id,
    wo.created_at,
    ev.dispatched_at,
    ev.on_site_at,
    COALESCE(wo.completed_at, ev.resolved_at) AS effective_completed_at,
    wo.completed_at,
    wo.labor_hours,
    wo.parts_cost_cad,
    COALESCE(ev.total_events, 0) AS total_events,
    CASE wo.priority
        WHEN 'CRITICAL' THEN 4.0
        WHEN 'HIGH' THEN 12.0
        WHEN 'MEDIUM' THEN 24.0
        WHEN 'LOW' THEN 72.0
        ELSE 48.0
    END AS sla_target_hours,
    DATEDIFF(MINUTE, wo.created_at, ev.dispatched_at) AS dispatch_response_mins,
    DATEDIFF(MINUTE, wo.created_at, COALESCE(wo.completed_at, ev.resolved_at)) / 60.0 AS resolution_hours
FROM work_orders AS wo
LEFT JOIN event_agg AS ev
    ON wo.wo_id = ev.wo_id;

GO