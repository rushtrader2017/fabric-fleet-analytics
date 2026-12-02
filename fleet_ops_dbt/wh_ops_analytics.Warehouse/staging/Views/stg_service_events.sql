create view [staging].[stg_service_events] as WITH source AS (
    SELECT * FROM [lh_ops_bronze].[dbo].[bronze_service_events]
)

SELECT
    TRIM(event_id) AS event_id,
    TRIM(wo_id) AS wo_id,
    TRIM(event_type) AS event_type,
    CAST(event_timestamp AS DATETIME2(0)) AS event_timestamp,
    TRIM(notes) AS notes
FROM source;

GO