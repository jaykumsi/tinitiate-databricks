# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Silver -> Gold (star schema + aggregates)
# MAGIC
# MAGIC A single streaming query reads the **Change Data Feed** of every Silver table that a Gold
# MAGIC model depends on (`triggers` in `GOLD_TABLES`) and emits `(gold_table, key)` pairs.
# MAGIC In `foreachBatch` each affected Gold table is recomputed **only for the changed keys**
# MAGIC (e.g. a new diagnosis recomputes just its encounter row in `fact_encounter`), while the
# MAGIC small aggregate tables are fully recomputed. `merge_gold` only rewrites rows whose hash
# MAGIC changed, so Gold's own Change Data Feed stays minimal for the Lakebase publisher.
# MAGIC
# MAGIC The first run sees the whole Silver snapshot as inserts, so it doubles as the initial build.
# MAGIC `run_mode = batch` -> availableNow, `streaming` -> continuous micro-batches.

# COMMAND ----------

# MAGIC %run ./common/config

# COMMAND ----------

# MAGIC %run ./common/medallion_lib

# COMMAND ----------

# MAGIC %run ./common/gold_models

# COMMAND ----------

def change_keys_stream():
    """Union of Silver CDFs -> (gold_table, gold_col, key). Pre-images are kept on purpose:
    if a claim moves to another encounter, both the old and the new encounter are recomputed."""
    streams = []
    for g, spec in GOLD_TABLES.items():
        for silver_t, col in spec.get("triggers", {}).items():
            silver_col, gold_col = col if isinstance(col, tuple) else (col, spec.get("key_col"))
            key = F.col(silver_col).cast("bigint") if silver_col else F.lit(None).cast("bigint")
            streams.append(spark.readStream.option("readChangeFeed", "true").table(silver_table(silver_t))
                                .select(F.lit(g).alias("gold_table"),
                                        F.lit(gold_col).cast("string").alias("gold_col"),
                                        key.alias("key")))
    out = streams[0]
    for s in streams[1:]:
        out = out.unionByName(s)
    return out


def process_gold_batch(batch_df, batch_id):
    changes = batch_df.distinct().persist()
    try:
        touched = {r.gold_table for r in changes.select("gold_table").distinct().collect()}
        for g, spec in GOLD_TABLES.items():          # dims before facts before aggregates
            if g not in touched:
                continue
            model = build_gold_df(g)
            if spec.get("full_refresh"):
                merge_gold(g, model)
            else:
                cols = [r.gold_col for r in changes.filter(F.col("gold_table") == g)
                                                   .select("gold_col").distinct().collect()]
                for key_col in cols:
                    keys = (changes.filter((F.col("gold_table") == g) & (F.col("gold_col") == key_col)
                                           & F.col("key").isNotNull())
                                   .select(F.col("key").cast(model.schema[key_col].dataType).alias(key_col))
                                   .distinct())
                    merge_gold(g, model, keys, key_col=key_col)
            print(f"batch {batch_id}: refreshed {g}")
    finally:
        changes.unpersist()


writer = (change_keys_stream().writeStream
          .queryName("gold_builder")
          .option("checkpointLocation", checkpoint("gold_builder"))
          .foreachBatch(process_gold_batch))
await_queries([stream_trigger(writer).start()])

# COMMAND ----------

# MAGIC %md ## Sample analytics on Gold

# COMMAND ----------

display(spark.sql(f"""
    SELECT f.facility_name, r.discharge_month, r.index_discharges, r.readmissions_30d, r.readmission_rate
    FROM {GOLD}.agg_readmissions_monthly r JOIN {GOLD}.dim_facility f USING (facility_id)
    ORDER BY r.discharge_month DESC, f.facility_name LIMIT 24"""))

# COMMAND ----------

display(spark.sql(f"""
    SELECT p.payer_name, sum(c.claim_count) AS claims, sum(c.total_billed_amount) AS billed,
           sum(c.total_paid_amount) AS paid, round(sum(c.denied_count) / sum(c.claim_count), 3) AS denial_rate
    FROM {GOLD}.agg_payer_claims_monthly c JOIN {GOLD}.dim_payer p USING (payer_id)
    GROUP BY p.payer_name ORDER BY billed DESC"""))
