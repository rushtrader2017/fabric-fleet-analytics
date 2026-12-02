CREATE TABLE [marts].[dim_assets] (
    [asset_id]          VARCHAR (8000) NULL,
    [asset_tag]         VARCHAR (8000) NULL,
    [asset_type]        VARCHAR (8000) NULL,
    [site_code]         VARCHAR (8000) NULL,
    [commissioned_date] DATE           NULL,
    [status]            VARCHAR (8000) NULL,
    [asset_age_days]    INT            NULL
);


GO