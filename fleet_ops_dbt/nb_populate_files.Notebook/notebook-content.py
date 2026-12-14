# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "3c8630d4-12a1-4dbc-8a1a-cf7082131569",
# META       "default_lakehouse_name": "lh_ops_bronze",
# META       "default_lakehouse_workspace_id": "e84605d5-bda0-4fcd-b4ac-33536fe76530",
# META       "known_lakehouses": [
# META         {
# META           "id": "3c8630d4-12a1-4dbc-8a1a-cf7082131569"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # This is a script to dynamically create sample data for lh_ops_bronze lakeshouse as a raw source data.

# MARKDOWN ********************

# not working 

# CELL ********************

from pyspark.sql import functions as F

sample_path = "Files/landing/2026/10"
df_sample_assets = spark.read.option("header", True).csv(f"{sample_path}/raw_assests.csv")
df_sample_events = spark.read.option("header", True).csv(f"{sample_path}/raw_service_events.csv")
df_sample_wos    = spark.read.option("header", True).csv(f"{sample_path}/raw_work_orders.csv")

print("Assets cols:", df_sample_assets.columns)
print("Events cols:", df_sample_events.columns)
print("Work orders cols:", df_sample_wos.columns)

NUM_ROWS = 1_000
OUT_DIR = "Files/synthetic/2026/10"

# 1. Assets (1,000 rows) -> matches stg_assets.sql
assets_df = (
    spark.range(1, NUM_ROWS + 1, numPartitions=4)
    .withColumn("asset_id", F.format_string("AST-%05d", F.col("id")))
    .withColumn("asset_tag", F.format_string("TAG-%06d", F.col("id")))
    .withColumn(
        "asset_type",
        F.when(F.rand(1) < 0.35, "Truck")
         .when(F.rand(2) < 0.65, "Van")
         .when(F.rand(3) < 0.88, "Loader")
         .otherwise("Trailer")
    )
    .withColumn(
        "site_code",
        F.when(F.rand(4) < 0.40, "YYC-01")
         .when(F.rand(5) < 0.75, "YEG-02")
         .otherwise("YVR-03")
    )
    .withColumn(
        "commissioned_date",
        F.date_add(F.lit("2024-01-01").cast("date"), (F.rand(6) * 1000).cast("int"))
    )
    .withColumn(
        "status",
        F.when(F.rand(7) < 0.82, "ACTIVE")
         .when(F.rand(8) < 0.94, "MAINTENANCE")
         .otherwise("OUT_OF_SERVICE")
    )
    .drop("id")
)

assets_df.write.mode("overwrite").parquet(f"{OUT_DIR}/assets")

# 2. Work Orders (1,000 rows) -> matches stg_work_orders.sql
work_orders_df = (
    spark.range(1, NUM_ROWS + 1, numPartitions=4)
    .withColumn("wo_id", F.format_string("WO-%06d", F.col("id")))
    .withColumn("asset_num", (F.floor(F.rand(11) * NUM_ROWS) + 1).cast("long"))
    .withColumn("asset_id", F.format_string("AST-%05d", F.col("asset_num")))
    .withColumn(
        "priority",
        F.when(F.rand(12) < 0.15, "HIGH")
         .when(F.rand(13) < 0.70, "MEDIUM")
         .otherwise("LOW")
    )
    .withColumn(
        "wo_type",
        F.when(F.rand(14) < 0.45, "Preventive")
         .when(F.rand(15) < 0.80, "Corrective")
         .otherwise("Inspection")
    )
    .withColumn(
        "created_at",
        F.expr(
            "timestamp '2025-01-01 00:00:00' + make_interval("
            "0, 0, 0, CAST(rand(16) * 650 AS INT), CAST(rand(17) * 24 AS INT), CAST(rand(18) * 60 AS INT), 0)"
        )
    )
    .withColumn(
        "completed_at",
        F.when(
            F.rand(19) < 0.75,
            F.expr("created_at + make_interval(0, 0, 0, CAST(rand(20) * 14 AS INT) + 1, CAST(rand(21) * 12 AS INT), 0, 0)")
        ).otherwise(F.lit(None).cast("timestamp"))
    )
    .withColumn("tech_num", (F.floor(F.rand(22) * 45) + 1).cast("int"))
    .withColumn("technician_id", F.format_string("TECH-%03d", F.col("tech_num")))
    .withColumn("labor_hours", F.round(F.rand(23) * 18 + 0.5, 2))
    .withColumn("parts_cost_cad", F.round(F.abs(F.randn(24)) * 850 + 50, 2))
    .drop("id", "asset_num", "tech_num")
)

work_orders_df.write.mode("overwrite").parquet(f"{OUT_DIR}/work_orders")

# 3. Service Events (1,000 rows) -> matches stg_service_events.sql
service_events_df = (
    spark.range(1, NUM_ROWS + 1, numPartitions=4)
    .withColumn("event_id", F.format_string("EVT-%06d", F.col("id")))
    .withColumn("wo_num", (F.floor(F.rand(31) * NUM_ROWS) + 1).cast("long"))
    .withColumn("wo_id", F.format_string("WO-%06d", F.col("wo_num")))
    .withColumn(
        "event_type",
        F.when(F.rand(32) < 0.45, "TelemetryPing")
         .when(F.rand(33) < 0.75, "Inspection")
         .when(F.rand(34) < 0.92, "FaultAlert")
         .otherwise("Refuel")
    )
    .withColumn(
        "event_timestamp",
        F.expr(
            "timestamp '2025-06-01 00:00:00' + make_interval("
            "0, 0, 0, CAST(rand(35) * 500 AS INT), CAST(rand(36) * 24 AS INT), CAST(rand(37) * 60 AS INT), 0)"
        )
    )
    .withColumn(
        "notes",
        F.when(F.rand(38) < 0.50, F.concat(F.lit("Routine check on "), F.col("wo_id")))
         .when(F.rand(39) < 0.85, F.lit("Diagnostic code logged"))
         .otherwise(F.lit(None).cast("string"))
    )
    .drop("id", "wo_num")
)

service_events_df.write.mode("overwrite").parquet(f"{OUT_DIR}/service_events")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
