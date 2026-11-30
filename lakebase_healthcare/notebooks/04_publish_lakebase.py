# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Gold -> Lakebase (managed Postgres serving layer)
# MAGIC
# MAGIC Reads the **Change Data Feed** of every Gold table, and per micro-batch:
# MAGIC 1. collects the primary keys that changed per table
# MAGIC 2. reads the *current* Gold rows for those keys (keys no longer in Gold = deletes)
# MAGIC 3. bulk-loads them into `hc_gold_stage` and upserts / deletes into `hc_gold` in Postgres
# MAGIC
# MAGIC Because it re-reads current state instead of replaying individual events, the publisher
# MAGIC is idempotent and order-independent - a failed batch is simply retried.
# MAGIC
# MAGIC > **No-code alternative:** Lakebase *synced tables* (Catalog Explorer -> Gold table ->
# MAGIC > Create -> Synced table) keep a Postgres copy of a Delta table in Snapshot, Triggered or
# MAGIC > Continuous mode. Use this notebook when you want full control of the Postgres DDL
# MAGIC > (indexes, views, types) and one transaction per table per batch.

# COMMAND ----------

# MAGIC %pip install -U databricks-sdk "psycopg[binary]>=3.1"

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %run ./common/config

# COMMAND ----------

# MAGIC %run ./common/medallion_lib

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

# COMMAND ----------

def gold_changes_stream():
    """Union of Gold CDFs -> (gold_table, pk_json)."""
    streams = [spark.readStream.option("readChangeFeed", "true").table(gold_table(t))
                    .select(F.lit(t).alias("gold_table"),
                            F.to_json(F.struct(*spec["pk"])).alias("pk_json"))
               for t, spec in GOLD_TABLES.items()]
    out = streams[0]
    for s in streams[1:]:
        out = out.unionByName(s)
    return out


def publish_batch(batch_df, batch_id):
    changes = batch_df.distinct().persist()
    try:
        tables = [r.gold_table for r in changes.select("gold_table").distinct().collect()]
        if not tables:
            return
        info = lakebase_conn_info()             # fresh OAuth token for every micro-batch
        for t in GOLD_TABLES:                   # dims first, so apps never see orphan facts
            if t not in tables:
                continue
            pk = GOLD_TABLES[t]["pk"]
            gold = spark.table(gold_table(t)).drop("_row_hash")
            keys = (changes.filter(F.col("gold_table") == t)
                           .select(F.from_json("pk_json", gold.select(*pk).schema).alias("k"))
                           .select("k.*").distinct())
            upserts = gold.join(keys, pk, "left_semi")
            deletes = keys.join(gold.select(*pk), pk, "left_anti")
            sync_table_to_lakebase(info, t, upserts, deletes, pk)
            print(f"batch {batch_id}: published {t}")
    finally:
        changes.unpersist()


writer = (gold_changes_stream().writeStream
          .queryName("lakebase_publisher")
          .option("checkpointLocation", checkpoint("lakebase_publisher"))
          .foreachBatch(publish_batch))
await_queries([stream_trigger(writer).start()])

# COMMAND ----------

# MAGIC %md ## Verify: row counts Delta Gold vs Lakebase

# COMMAND ----------

info = lakebase_conn_info()
with pg_connect(info) as conn:
    pg_counts = {t: conn.execute(f'SELECT count(*) FROM {LAKEBASE_SCHEMA}."{t}"').fetchone()[0] for t in GOLD_TABLES}

display(spark.createDataFrame(
    [(t, spark.table(gold_table(t)).count(), pg_counts[t]) for t in GOLD_TABLES],
    "table STRING, gold_delta_rows BIGINT, lakebase_rows BIGINT"))

# COMMAND ----------

with pg_connect(info) as conn:
    rows = conn.execute(f"SELECT * FROM {LAKEBASE_SCHEMA}.vw_patient_360 ORDER BY lifetime_billed DESC LIMIT 10").fetchall()
for r in rows:
    print(r)
