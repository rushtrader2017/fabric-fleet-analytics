WITH work_orders AS (
    SELECT * FROM {{ ref('stg_work_orders') }}
),

events_summary AS (
    SELECT
        wo_id,
        MIN(CASE WHEN event_type = 'Dispatched' THEN CAST(event_timestamp AS DATETIME2(0)) END) AS dispatched_at,
        COUNT(*) AS total_events
    FROM {{ source('bronze_ops', 'bronze_service_events') }}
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
    wo.completed_at,
    CASE WHEN wo.completed_at IS NULL THEN 'Open' ELSE 'Closed' END AS wo_status,
    DATEDIFF(MINUTE, wo.created_at, ev.dispatched_at) AS dispatch_response_mins,
    DATEDIFF(MINUTE, wo.created_at, wo.completed_at) / 60.0 AS total_resolution_hours,
    wo.labor_hours,
    wo.parts_cost_cad,
    (wo.labor_hours * 125.00) + wo.parts_cost_cad AS total_estimated_cost_cad,
    COALESCE(ev.total_events, 0) AS total_events
FROM work_orders AS wo
LEFT JOIN events_summary AS ev
    ON wo.wo_id = ev.wo_id