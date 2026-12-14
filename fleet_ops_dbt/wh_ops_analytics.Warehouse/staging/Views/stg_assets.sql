create view [staging].[stg_assets] as WITH source AS (
    SELECT * FROM [lh_ops_bronze].[dbo].[bronze_assets]
),

deduplicated AS (
    SELECT
        TRIM(asset_id) AS asset_id,
        TRIM(asset_tag) AS asset_tag,
        TRIM(asset_type) AS asset_type,
        UPPER(TRIM(site_code)) AS site_code,
        CAST(commissioned_date AS DATE) AS commissioned_date,
        UPPER(TRIM(status)) AS status,
        ROW_NUMBER() OVER (
            PARTITION BY TRIM(asset_id)
            ORDER BY commissioned_date DESC
        ) AS row_num
    FROM source
)

SELECT
    asset_id,
    asset_tag,
    asset_type,
    site_code,
    commissioned_date,
    status
FROM deduplicated
WHERE row_num = 1;

GO