# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Setup (idempotent)
# MAGIC Creates the Unity Catalog objects for the medallion lakehouse:
# MAGIC
# MAGIC | Schema | Contents |
# MAGIC |---|---|
# MAGIC | `bronze` | raw, append-only copy of every source change (batch extracts + CDC events) |
# MAGIC | `silver` | cleansed, de-duplicated, validated current state (SCD1) / history (SCD2: patients, encounters, claims) |
# MAGIC | `gold`   | star schema + aggregates; the Change Data Feed of these tables feeds Lakebase |
# MAGIC | `ops`    | watermarks, CDC offsets, DQ quarantine, streaming checkpoints volume |
# MAGIC
# MAGIC Every table is created **empty with Change Data Feed enabled** before any data arrives,
# MAGIC so downstream streams see every change from the first load onward.
# MAGIC Safe to re-run: existing objects are left untouched.

# COMMAND ----------

# MAGIC %run ./common/config

# COMMAND ----------

# MAGIC %run ./common/medallion_lib

# COMMAND ----------

# MAGIC %run ./common/gold_models

# COMMAND ----------

dbutils.widgets.dropdown("reset", "no", ["no", "yes"], "DROP everything first (dev only)")

if dbutils.widgets.get("reset") == "yes":
    for s in ("bronze", "silver", "gold", "ops"):
        spark.sql(f"DROP SCHEMA IF EXISTS {CATALOG}.{s} CASCADE")
    print("Schemas dropped")

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
for s, comment in [("bronze", "Raw source changes"), ("silver", "Cleansed and conformed"),
                   ("gold", "Star schema and aggregates"), ("ops", "Pipeline control")]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{s} COMMENT '{comment}'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {OPS}.checkpoints COMMENT 'Structured Streaming checkpoints'")

# COMMAND ----------

# Control tables
spark.sql(f"""CREATE TABLE IF NOT EXISTS {OPS}.watermarks (
    source_table STRING, watermark STRING, rows_loaded BIGINT, updated_at TIMESTAMP)
    COMMENT 'Batch JDBC high-water mark (max modified_at) per source table'""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {OPS}.cdc_offsets (
    source_table STRING, last_lsn STRING, rows_loaded BIGINT, updated_at TIMESTAMP)
    COMMENT 'Last SQL Server CDC LSN processed per source table'""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {OPS}.dq_quarantine (
    source_table STRING, failed_rules ARRAY<STRING>, record STRING, quarantined_at TIMESTAMP)
    COMMENT 'Rows rejected by Silver data-quality rules'""")

# COMMAND ----------

# If a table's SCD type changed in config (e.g. encounters 1 -> 2), its Silver table has the wrong
# shape. Drop it and reset its stream checkpoint: Silver is rebuilt from Bronze (which keeps every
# change event) on the next 02_silver run. Gold's checkpoint is reset too, because it streams the
# Silver Change Data Feed of the recreated table; Gold merges are idempotent so it simply re-syncs.
# Stop the streaming job before running this.
def _scd_mismatch(t):
    if not spark.catalog.tableExists(silver_table(t)):
        return False
    return ("is_current" in spark.table(silver_table(t)).columns) != (SOURCE_TABLES[t]["scd"] == 2)

rebuild = [t for t in SOURCE_TABLES if _scd_mismatch(t)]
for t in rebuild:
    spark.sql(f"DROP TABLE {silver_table(t)}")
    dbutils.fs.rm(checkpoint(f"silver_{t}"), True)
    print(f"SCD type changed -> {silver_table(t)} will be rebuilt from Bronze")
if rebuild:
    dbutils.fs.rm(checkpoint("gold_builder"), True)

created = []
for t in SOURCE_TABLES:
    bronze_schema = T.StructType(source_schema(t).fields + spark.createDataFrame([], BRONZE_META_SCHEMA).schema.fields)
    if ensure_table(bronze_table(t), bronze_schema, cdf=False):   # bronze is append-only; streams read it directly
        created.append(bronze_table(t))
    if ensure_table(silver_table(t), silver_schema(t)):
        created.append(silver_table(t))

for t in GOLD_TABLES:            # dict order: dim_date first (agg_daily_census reads it)
    if ensure_table(gold_table(t), gold_schema(t)):
        created.append(gold_table(t))

# dim_date is static - populate it once
merge_gold("dim_date", build_gold_df("dim_date"))

print(f"Created {len(created)} tables")
for c in created:
    print("  ", c)

# COMMAND ----------

display(spark.sql(f"SHOW TABLES IN {GOLD}"))
