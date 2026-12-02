create view [staging].[stg_work_orders] as WITH source AS (
    SELECT * FROM [lh_ops_bronze].[dbo].[bronze_work_orders]
),

deduplicated AS (
    SELECT
        wo_id,
        asset_id,
        UPPER(TRIM(priority)) AS priority,
        TRIM(wo_type) AS wo_type,
        CAST(created_at AS DATETIME2(0)) AS created_at,
        CAST(NULLIF(completed_at, '') AS DATETIME2(0)) AS completed_at,
        technician_id,
        CAST(labor_hours AS DECIMAL(10, 2)) AS labor_hours,
        CAST(parts_cost_cad AS DECIMAL(12, 2)) AS parts_cost_cad,
        ROW_NUMBER() OVER (
            PARTITION BY wo_id
            ORDER BY created_at DESC
        ) AS row_num
    FROM source
)

SELECT
    wo_id,
    asset_id,
    priority,
    wo_type,
    created_at,
    completed_at,
    technician_id,
    labor_hours,
    parts_cost_cad
FROM deduplicated
WHERE row_num = 1;

GO