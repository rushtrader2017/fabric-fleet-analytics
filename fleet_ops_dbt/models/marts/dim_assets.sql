WITH assets AS (
    SELECT * FROM {{ ref('stg_assets') }}
)

SELECT
    asset_id,
    asset_tag,
    asset_type,
    site_code,
    commissioned_date,
    status,
    DATEDIFF(DAY, commissioned_date, CAST(GETDATE() AS DATE)) AS asset_age_days
FROM assets