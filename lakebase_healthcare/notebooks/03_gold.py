# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Silver -> Gold in Lakebase Postgres (star schema + aggregates)
# MAGIC
# MAGIC **The Gold layer lives only in Lakebase** (schema `hc_gold`). There is no Delta copy of
# MAGIC Gold, so no duplicate storage and no separate publish step.
# MAGIC
# MAGIC A single streaming query reads the **Change Data Feed** of every Silver table that a Gold
# MAGIC model depends on (`triggers` in `GOLD_TABLES`) and emits `(gold_table, key)` pairs.
# MAGIC In `foreachBatch` each affected Gold table is recomputed in Spark **only for the changed
# MAGIC keys** (e.g. a new diagnosis recomputes just its encounter row in `fact_encounter`), while
# MAGIC the small aggregate tables are fully recomputed. The rows are then written into Postgres
# MAGIC with a staged `INSERT ... ON CONFLICT` that only rewrites rows whose `_row_hash` changed.
# MAGIC
# MAGIC The first run sees the whole Silver snapshot as inserts, so it doubles as the initial build.
# MAGIC `run_mode = batch` -> availableNow, `streaming` -> continuous micro-batches.

# COMMAND ----------

# MAGIC %pip install -U databricks-sdk "psycopg[binary]>=3.1"

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %run ./common/config

# COMMAND ----------

# MAGIC %run ./common/medallion_lib

# COMMAND ----------

# MAGIC %run ./common/gold_models

# COMMAND ----------

# MAGIC %run ./common/lakebase

# COMMAND ----------

import os

dbutils.widgets.dropdown("init_schema", "yes", ["yes", "no"], "Run Lakebase DDL first")

if dbutils.widgets.get("init_schema") == "yes":
    ddl_path = os.path.abspath(os.path.join(os.getcwd(), "..", "sql", "lakebase", "01_create_gold_schema.sql"))
    with open(ddl_path) as f:
        run_pg_script(f.read())
    print(f"Applied {ddl_path}")

# dim_date is static: load it once, when the Postgres table is still empty.
_info = lakebase_conn_info()
if pg_query(_info, f"SELECT count(*) FROM {gold_pg_table('dim_date')}")[0][0] == 0:
    sync_gold_to_lakebase(_info, "dim_date", with_row_hash(build_gold_df("dim_date"), GOLD_TABLES["dim_date"]["pk"]),
                          GOLD_TABLES["dim_date"]["pk"])
    print("Loaded hc_gold.dim_date")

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
    changes = try_persist(batch_df.distinct())
    try:
        touched = {r.gold_table for r in changes.select("gold_table").distinct().collect()}
        if not touched:
            return
        # batch (availableNow, also serverless): the token fetched on the driver at the start of the run
        # (valid ~1h). Serverless runs foreachBatch in a separate process that may not have workspace
        # auth. streaming (classic compute, runs for days): a fresh token for every micro-batch.
        info = _info if RUN_MODE == "batch" else lakebase_conn_info()
        for g, spec in GOLD_TABLES.items():          # dims before facts before aggregates
            if g not in touched:
                continue
            pk = spec["pk"]
            model = with_row_hash(build_gold_df(g), pk)
            if spec.get("full_refresh"):
                sync_gold_to_lakebase(info, g, model, pk)
            else:
                cols = [r.gold_col for r in changes.filter(F.col("gold_table") == g)
                                                   .select("gold_col").distinct().collect()]
                for key_col in cols:
                    keys = (changes.filter((F.col("gold_table") == g) & (F.col("gold_col") == key_col)
                                           & F.col("key").isNotNull())
                                   .select(F.col("key").cast(model.schema[key_col].dataType).alias(key_col))
                                   .distinct())
                    rows = model.join(keys, key_col, "left_semi")
                    # Deletes only on the table's own key. A secondary trigger column (e.g. patient_id
                    # on fact_encounter) only upserts: a row that moved to another patient must stay.
                    sync_gold_to_lakebase(info, g, rows, pk, keys=keys, key_col=key_col,
                                          delete_missing=(key_col == spec["key_col"]))
            print(f"batch {batch_id}: refreshed hc_gold.{g}")
    finally:
        try_unpersist(changes)


writer = (change_keys_stream().writeStream
          .queryName("gold_lakebase")
          .option("checkpointLocation", checkpoint("gold_lakebase"))
          .foreachBatch(process_gold_batch))
await_queries([stream_trigger(writer).start()])

# COMMAND ----------

# MAGIC %md ## Checks and sample analytics (run in Lakebase Postgres)

# COMMAND ----------

info = lakebase_conn_info()
display(spark.createDataFrame(
    [(t, pg_query(info, f"SELECT count(*) FROM {gold_pg_table(t)}")[0][0]) for t in GOLD_TABLES],
    "table STRING, lakebase_rows BIGINT"))

# COMMAND ----------

for r in pg_query(info, f"""
        SELECT f.facility_name, r.discharge_month, r.index_discharges, r.readmissions_30d, r.readmission_rate
        FROM {LAKEBASE_SCHEMA}.agg_readmissions_monthly r JOIN {LAKEBASE_SCHEMA}.dim_facility f USING (facility_id)
        ORDER BY r.discharge_month DESC, f.facility_name LIMIT 24"""):
    print(r)

# COMMAND ----------

for r in pg_query(info, f"SELECT * FROM {LAKEBASE_SCHEMA}.vw_patient_360 ORDER BY lifetime_billed DESC LIMIT 10"):
    print(r)
