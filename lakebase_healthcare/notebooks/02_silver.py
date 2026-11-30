# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Bronze -> Silver (cleanse, validate, de-duplicate, apply CDC)
# MAGIC
# MAGIC One Structured Streaming query per source table reads the append-only Bronze table and,
# MAGIC in `foreachBatch`:
# MAGIC 1. **cleanses** values (`CLEANSE_RULES` in config: casing, gender codes, zip, phone...)
# MAGIC 2. **validates** rows (`DQ_RULES`) - failures go to `ops.dq_quarantine`
# MAGIC 3. **merges** into Silver
# MAGIC    * SCD1 tables: latest version per key wins; `DELETE` events remove the row
# MAGIC    * SCD2 `patients`, `encounters`, `claims`: every real attribute change becomes a new version
# MAGIC      (`effective_from`, `effective_to`, `is_current`)
# MAGIC
# MAGIC **Batch vs streaming is only the trigger** (`run_mode` widget):
# MAGIC `batch` = `availableNow` (process what is in Bronze, then stop) - `streaming` = every 30 s.
# MAGIC Both share the same checkpoint, so you can switch between them freely
# MAGIC (just never run both at the same time).

# COMMAND ----------

# MAGIC %run ./common/config

# COMMAND ----------

# MAGIC %run ./common/medallion_lib

# COMMAND ----------

dbutils.widgets.text("tables", "", "Comma-separated subset of tables (blank = all)")
selected = [s.strip() for s in dbutils.widgets.get("tables").split(",") if s.strip()] or list(SOURCE_TABLES)


def start_silver_stream(t):
    writer = (spark.readStream.table(bronze_table(t))
                   .writeStream
                   .queryName(f"silver_{t}")
                   .option("checkpointLocation", checkpoint(f"silver_{t}"))
                   .foreachBatch(lambda df, batch_id, t=t: process_silver_batch(t, df)))
    return stream_trigger(writer).start()


queries = [start_silver_stream(t) for t in selected]
await_queries(queries)

# COMMAND ----------

# MAGIC %md ## Checks

# COMMAND ----------

display(spark.sql(f"""
    SELECT source_table, explode(failed_rules) AS rule, count(*) AS rows
    FROM {OPS}.dq_quarantine GROUP BY ALL ORDER BY rows DESC"""))

# COMMAND ----------

# SCD2 example: patients with more than one version (same pattern for encounters / claims)
display(spark.sql(f"""
    SELECT patient_id, city, zip_code, effective_from, effective_to, is_current
    FROM {SILVER}.patients
    WHERE patient_id IN (SELECT patient_id FROM {SILVER}.patients GROUP BY patient_id HAVING count(*) > 1)
    ORDER BY patient_id, effective_from"""))

# COMMAND ----------

# SCD2 example: claim adjudication trail (SUBMITTED -> PAID / DENIED)
display(spark.sql(f"""
    SELECT claim_id, claim_status, allowed_amount, paid_amount, paid_date, effective_from, effective_to, is_current
    FROM {SILVER}.claims
    WHERE claim_id IN (SELECT claim_id FROM {SILVER}.claims GROUP BY claim_id HAVING count(*) > 1)
    ORDER BY claim_id, effective_from
    LIMIT 50"""))
