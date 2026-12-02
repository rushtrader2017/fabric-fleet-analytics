// This model is used to create a fact table for work orders, including SLA information and cost calculations.

WITH sla AS (
    SELECT * FROM {{ ref('int_work_order_sla') }}
)

SELECT
    wo_id,
    asset_id,
    priority,
    wo_type,
    technician_id,
    created_at,
    dispatched_at,
    on_site_at,
    completed_at,
    CASE WHEN completed_at IS NULL THEN 'Open' ELSE 'Closed' END AS wo_status,
    dispatch_response_mins,
    resolution_hours AS total_resolution_hours,
    sla_target_hours,
    CASE
        WHEN completed_at IS NULL THEN NULL
        WHEN resolution_hours <= sla_target_hours THEN 1
        ELSE 0
    END AS is_sla_met,
    labor_hours,
    parts_cost_cad,
    (labor_hours * 125.00) + parts_cost_cad AS total_estimated_cost_cad,
    total_events
FROM sla