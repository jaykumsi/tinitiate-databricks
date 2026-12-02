# Databricks notebook source
# MAGIC %md
# MAGIC # 01 (batch) - SQL Server -> Bronze via JDBC incremental extract
# MAGIC
# MAGIC For each source table:
# MAGIC 1. read the last high-water mark from `ops.watermarks` (first run = full load)
# MAGIC 2. `SELECT * FROM hc.<table> WHERE modified_at >= <watermark>`
# MAGIC 3. append the rows to `bronze.<table>` with `_op = 'UPSERT'` + ingestion metadata
# MAGIC 4. store the new watermark = `max(modified_at)` of the extract
# MAGIC
# MAGIC `>=` (not `>`) is deliberate: rows that share the boundary timestamp are re-read rather
# MAGIC than missed; Silver ignores the duplicates.
# MAGIC
# MAGIC With `source_system = demo` the same extract reads the Delta tables in `demo_source` instead
# MAGIC of SQL Server (see `00_demo_source`).
# MAGIC
# MAGIC **Limitation:** a watermark extract cannot see hard DELETEs. Use the CDC streaming
# MAGIC ingestion (`01_bronze_stream_cdc`) when deletes matter, or run it periodically.

# COMMAND ----------

# MAGIC %run ./common/config

# COMMAND ----------

# MAGIC %run ./common/medallion_lib

# COMMAND ----------

dbutils.widgets.text("tables", "", "Comma-separated subset of tables (blank = all)")
dbutils.widgets.dropdown("full_reload", "no", ["no", "yes"], "Ignore watermarks")

selected = [s.strip() for s in dbutils.widgets.get("tables").split(",") if s.strip()] or list(SOURCE_TABLES)
full_reload = dbutils.widgets.get("full_reload") == "yes"
batch_id = datetime.now(timezone.utc).strftime("jdbc-%Y%m%dT%H%M%SZ")

# COMMAND ----------

results = []
for t in selected:
    wm = None if full_reload else get_control(f"{OPS}.watermarks", t, "watermark")
    where = f"WHERE modified_at >= '{wm}'" if wm else ""
    cols = ", ".join(source_cols(t))
    if SOURCE_SYSTEM == "demo":   # Delta stand-in for SQL Server (00_demo_source), same watermark logic
        src = spark.sql(f"SELECT {cols} FROM {DEMO_SOURCE}.{t} {where}")
        mode = "batch_demo"
    else:
        src = read_sqlserver(f"SELECT {cols} FROM {SQLSERVER_SCHEMA}.{t} {where}")
        mode = "batch_jdbc"

    df = add_bronze_meta(conform_to_source(t, src), op="UPSERT", ingest_mode=mode, batch_id=batch_id)
    df = try_persist(df)
    stats = df.agg(F.count("*").alias("n"),
                   F.date_format(F.max("modified_at"), "yyyy-MM-dd HH:mm:ss.SSSSSS").alias("max_ts")).first()
    if stats.n > 0:
        append_bronze(t, df)
        set_control(f"{OPS}.watermarks", t, {"watermark": stats.max_ts, "rows_loaded": stats.n})
    try_unpersist(df)
    results.append((t, wm, stats.max_ts or wm, stats.n))
    print(f"{t:<15} from {wm or 'beginning':<28} rows={stats.n}")

# COMMAND ----------

display(spark.createDataFrame(results, "table STRING, from_watermark STRING, new_watermark STRING, rows BIGINT"))
