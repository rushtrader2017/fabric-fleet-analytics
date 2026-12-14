CREATE TABLE [marts].[fct_work_orders] (
    [wo_id]                    VARCHAR (8000)  NULL,
    [asset_id]                 VARCHAR (8000)  NULL,
    [priority]                 VARCHAR (8000)  NULL,
    [wo_type]                  VARCHAR (8000)  NULL,
    [technician_id]            VARCHAR (8000)  NULL,
    [created_at]               DATETIME2 (0)   NULL,
    [dispatched_at]            DATETIME2 (0)   NULL,
    [on_site_at]               DATETIME2 (0)   NULL,
    [completed_at]             DATETIME2 (0)   NULL,
    [wo_status]                VARCHAR (6)     NOT NULL,
    [dispatch_response_mins]   INT             NULL,
    [total_resolution_hours]   NUMERIC (17, 6) NULL,
    [sla_target_hours]         NUMERIC (3, 1)  NOT NULL,
    [is_sla_met]               INT             NULL,
    [labor_hours]              DECIMAL (10, 2) NULL,
    [parts_cost_cad]           DECIMAL (12, 2) NULL,
    [total_estimated_cost_cad] NUMERIC (17, 4) NULL,
    [total_events]             INT             NULL
);


GO