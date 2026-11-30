# Databricks notebook source
# MAGIC %md
# MAGIC # Medallion library
# MAGIC Reusable functions for Bronze / Silver / Gold. Load **after** config:
# MAGIC ```
# MAGIC %run ./common/config
# MAGIC %run ./common/medallion_lib
# MAGIC ```
# MAGIC Every write here is idempotent, so a re-run of a failed micro-batch never duplicates data.

# COMMAND ----------

from datetime import datetime, timezone
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T
from delta.tables import DeltaTable

BRONZE_META_COLS = [f.name for f in spark.createDataFrame([], BRONZE_META_SCHEMA).schema]
FIRST_VERSION_TS = "1900-01-01 00:00:00"   # effective_from of the first SCD2 version of a key


def bronze_table(t):  return f"{BRONZE}.{t}"
def silver_table(t):  return f"{SILVER}.{t}"
def gold_table(t):    return f"{GOLD}.{t}"


def source_schema(t) -> T.StructType:
    return spark.createDataFrame([], SOURCE_TABLES[t]["schema"]).schema


def source_cols(t):
    return [f.name for f in source_schema(t)]


def _nullable(schema: T.StructType) -> T.StructType:
    return T.StructType([T.StructField(f.name, f.dataType, True) for f in schema])


def ensure_table(name, schema: T.StructType, cdf=True):
    """Create an empty Delta table (Change Data Feed on) if it does not exist yet."""
    if spark.catalog.tableExists(name):
        return False
    spark.createDataFrame([], _nullable(schema)).write.format("delta").saveAsTable(name)
    if cdf:
        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
    return True


def silver_schema(t) -> T.StructType:
    extra = "_source_ts TIMESTAMP, _lsn STRING, _silver_updated_at TIMESTAMP"
    if SOURCE_TABLES[t]["scd"] == 2:
        extra = ("row_hash STRING, effective_from TIMESTAMP, effective_to TIMESTAMP, is_current BOOLEAN, "
                 + extra)
    return T.StructType(source_schema(t).fields + spark.createDataFrame([], extra).schema.fields)


def conform_to_source(t, df: DataFrame) -> DataFrame:
    """Select + cast the source columns in the canonical order/type."""
    return df.select(*[F.col(f.name).cast(f.dataType).alias(f.name) for f in source_schema(t)])

# COMMAND ----------

# MAGIC %md ## Bronze helpers

# COMMAND ----------

def add_bronze_meta(df: DataFrame, op, ingest_mode, batch_id, lsn_col=None, op_col=None) -> DataFrame:
    return (df
            .withColumn("_op", F.col(op_col) if op_col else F.lit(op))
            .withColumn("_source_ts", F.col("modified_at"))
            .withColumn("_lsn", F.col(lsn_col) if lsn_col else F.lit(None).cast("string"))
            .withColumn("_ingest_ts", F.current_timestamp())
            .withColumn("_ingest_mode", F.lit(ingest_mode))
            .withColumn("_batch_id", F.lit(str(batch_id))))


def append_bronze(t, df: DataFrame):
    df.select(*source_cols(t), *BRONZE_META_COLS).write.format("delta").mode("append").saveAsTable(bronze_table(t))


def get_control(table, source_table, col):
    rows = spark.table(table).filter(F.col("source_table") == source_table).select(col).collect()
    return rows[0][0] if rows else None


def set_control(table, source_table, values: dict):
    """Upsert one row of an ops control table (watermarks / cdc_offsets)."""
    schema = spark.table(table).schema
    row = {"source_table": source_table, **values, "updated_at": datetime.now(timezone.utc)}
    src = spark.createDataFrame([tuple(row.get(f.name) for f in schema)], schema)
    (DeltaTable.forName(spark, table).alias("t")
     .merge(src.alias("s"), "t.source_table = s.source_table")
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())

# COMMAND ----------

# MAGIC %md ## Silver helpers: cleanse -> data quality -> SCD1 / SCD2 merge

# COMMAND ----------

def cleanse(t, df: DataFrame) -> DataFrame:
    for c, expr in CLEANSE_RULES.get(t, {}).items():
        df = df.withColumn(c, F.expr(expr))
    return df


def split_dq(t, df: DataFrame):
    """Returns (good_df, bad_df). Deletes always pass (they only need the key)."""
    pk = SOURCE_TABLES[t]["pk"]
    rules = {f"{k}_not_null": f"{k} IS NOT NULL" for k in pk}
    rules.update(DQ_RULES.get(t, {}))
    checks = [F.when(~(F.coalesce(F.expr(cond), F.lit(False)) | (F.col("_op") == "DELETE")), F.lit(name))
              for name, cond in rules.items()]
    df = df.withColumn("_dq_failures", F.filter(F.array(*checks), lambda x: x.isNotNull()))
    good = df.filter(F.size("_dq_failures") == 0).drop("_dq_failures")
    bad = df.filter(F.size("_dq_failures") > 0)
    return good, bad


def quarantine(t, bad: DataFrame):
    (bad.select(F.lit(t).alias("source_table"),
                F.col("_dq_failures").alias("failed_rules"),
                F.to_json(F.struct(*source_cols(t), "_op", "_source_ts", "_lsn")).alias("record"),
                F.current_timestamp().alias("quarantined_at"))
        .write.format("delta").mode("append").saveAsTable(f"{OPS}.dq_quarantine"))


_ORDER = [F.col("_source_ts"), F.col("_lsn").asc_nulls_first()]
_IS_NEWER = ("(s._source_ts > t._source_ts OR "
             "(s._source_ts = t._source_ts AND coalesce(s._lsn, '') > coalesce(t._lsn, '')))")


def apply_scd1(t, changes: DataFrame):
    """Keep only the latest state of each key. Deletes remove the row."""
    pk = SOURCE_TABLES[t]["pk"]
    cols = source_cols(t)
    w = Window.partitionBy(*pk).orderBy(F.col("_source_ts").desc(), F.col("_lsn").desc_nulls_last())
    latest = (changes.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")
                     .select(*cols, "_op", "_source_ts", "_lsn"))
    values = {c: f"s.{c}" for c in cols + ["_source_ts", "_lsn"]}
    values["_silver_updated_at"] = "current_timestamp()"
    (DeltaTable.forName(spark, silver_table(t)).alias("t")
     .merge(latest.alias("s"), " AND ".join(f"t.{k} = s.{k}" for k in pk))
     .whenMatchedDelete(condition="s._op = 'DELETE' AND s._source_ts >= t._source_ts")
     .whenMatchedUpdate(condition=f"s._op <> 'DELETE' AND {_IS_NEWER}", set=values)
     .whenNotMatchedInsert(condition="s._op <> 'DELETE'", values=values)
     .execute())


def apply_scd2(t, changes: DataFrame):
    """
    Type 2 history: every real change of a tracked column creates a new version.
      * effective_from / effective_to / is_current describe each version's validity
      * the first version of a key starts at 1900-01-01 so historical facts always find it
      * a DELETE closes the current version without opening a new one
      * replays and out-of-order (older) events are ignored -> idempotent
    """
    pk = SOURCE_TABLES[t]["pk"]
    assert len(pk) == 1, "SCD2 helper expects a single-column key"
    k = pk[0]
    cols = source_cols(t)
    tracked = [c for c in cols if c not in pk and c != "modified_at"]
    row_hash = F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("<null>")) for c in tracked]), 256)

    new = (changes.select(*cols, "_op", "_source_ts", "_lsn")
                  .withColumn("row_hash", row_hash)
                  .dropDuplicates([k, "_source_ts", "_lsn", "_op"]))
    batch_keys = new.select(k).distinct()
    silver = spark.table(silver_table(t))
    current = (silver.filter("is_current").join(batch_keys, k, "left_semi")
                     .select(k, F.col("row_hash").alias("_cur_hash"),
                             F.col("_source_ts").alias("_cur_ts"), F.col("_lsn").alias("_cur_lsn")))
    has_history = silver.select(k).distinct().join(batch_keys, k, "left_semi").withColumn("_has_hist", F.lit(True))

    w = Window.partitionBy(k).orderBy(*_ORDER)
    events = (new.join(current, k, "left").join(has_history, k, "left")
                 # drop events older than (or equal to) what Silver already has
                 .filter("_cur_ts IS NULL OR _source_ts > _cur_ts OR "
                         "(_source_ts = _cur_ts AND coalesce(_lsn, '') > coalesce(_cur_lsn, ''))")
                 .withColumn("_prev_hash", F.lag("row_hash").over(w))
                 .withColumn("_prev_op", F.lag("_op").over(w))
                 .withColumn("_prev_hash", F.when(F.col("_prev_op").isNull(), F.col("_cur_hash"))
                                            .otherwise(F.col("_prev_hash"))))
    # keep only real changes (deletes, re-inserts after delete, or a different hash)
    kept = events.filter("_op = 'DELETE' OR _prev_op = 'DELETE' OR _prev_hash IS NULL OR row_hash <> _prev_hash")
    kept = (kept.withColumn("_next_ts", F.lead("_source_ts").over(w))
                .withColumn("_is_first", F.row_number().over(w) == 1))

    inserts = (kept.filter("_op <> 'DELETE'")
                   .withColumn("effective_from",
                               F.when(F.col("_is_first") & F.col("_has_hist").isNull(),
                                      F.lit(FIRST_VERSION_TS).cast("timestamp"))
                                .otherwise(F.col("_source_ts")))
                   .withColumn("effective_to", F.col("_next_ts"))
                   .withColumn("is_current", F.col("_next_ts").isNull())
                   .withColumn("_merge_key", F.lit(None).cast(new.schema[k].dataType))
                   .withColumn("_close_ts", F.lit(None).cast("timestamp")))
    closes = (kept.filter("_is_first AND _cur_ts IS NOT NULL")
                  .withColumn("_merge_key", F.col(k))
                  .withColumn("_close_ts", F.col("_source_ts")))
    out_cols = cols + ["row_hash", "_source_ts", "_lsn", "_merge_key", "_close_ts"]
    staged = (inserts.select(*out_cols, "effective_from", "effective_to", "is_current")
              .unionByName(closes.select(*out_cols), allowMissingColumns=True))

    insert_values = {c: f"s.{c}" for c in cols + ["row_hash", "effective_from", "effective_to",
                                                  "is_current", "_source_ts", "_lsn"]}
    insert_values["_silver_updated_at"] = "current_timestamp()"
    (DeltaTable.forName(spark, silver_table(t)).alias("t")
     .merge(staged.alias("s"), f"t.{k} = s._merge_key AND t.is_current = true")
     .whenMatchedUpdate(set={"is_current": "false", "effective_to": "s._close_ts",
                             "_silver_updated_at": "current_timestamp()"})
     .whenNotMatchedInsert(condition="s._merge_key IS NULL", values=insert_values)
     .execute())


def process_silver_batch(t, batch_df: DataFrame):
    batch_df = batch_df.persist()
    try:
        good, bad = split_dq(t, cleanse(t, batch_df))
        if not bad.isEmpty():
            quarantine(t, bad)
        if SOURCE_TABLES[t]["scd"] == 2:
            apply_scd2(t, good)
        else:
            apply_scd1(t, good)
    finally:
        batch_df.unpersist()

# COMMAND ----------

# MAGIC %md ## Gold helper: hash-compare MERGE (full or keyed)

# COMMAND ----------

def with_row_hash(df: DataFrame, pk) -> DataFrame:
    payload = [c for c in df.columns if c not in pk]
    return df.withColumn("_row_hash", F.sha2(F.to_json(F.struct(*payload)), 256))


def merge_gold(t, df: DataFrame, keys: DataFrame = None, key_col=None):
    """
    keys is None -> full sync: insert/update changed rows, delete rows no longer produced.
    keys given   -> keyed sync: only rows whose key_col (default spec key_col) is in `keys`
                    are touched (incremental).
    Updates fire only when the row hash differs, so the Gold Change Data Feed contains
    real changes only (this is what drives the Lakebase publisher).
    """
    spec = GOLD_TABLES[t]
    pk = spec["pk"]
    cond = " AND ".join(f"t.{c} <=> s.{c}" for c in pk)
    df = with_row_hash(df, pk)
    cols = df.columns
    values = {c: f"s.{c}" for c in cols}
    values["_gold_updated_at"] = "current_timestamp()"
    target = DeltaTable.forName(spark, gold_table(t)).alias("t")

    if keys is None:
        (target.merge(df.alias("s"), cond)
         .whenMatchedUpdate(condition="t._row_hash <> s._row_hash", set=values)
         .whenNotMatchedInsert(values=values)
         .whenNotMatchedBySourceDelete()
         .execute())
        return

    key_col = key_col or spec["key_col"]
    src = df.join(keys, key_col, "left_semi").withColumn("_deleted", F.lit(False))
    staged = src
    if key_col == spec["key_col"]:
        # Deletes only on the table's own key. A secondary trigger column (e.g. patient_id on
        # fact_encounter) only upserts: a row that moved to another patient must not be dropped.
        gone = (spark.table(gold_table(t)).join(keys, key_col, "left_semi")
                     .select(*pk).join(src.select(*pk), pk, "left_anti")
                     .withColumn("_deleted", F.lit(True)))
        staged = src.unionByName(gone, allowMissingColumns=True)
    (target.merge(staged.alias("s"), cond)
     .whenMatchedDelete(condition="s._deleted")
     .whenMatchedUpdate(condition="NOT s._deleted AND t._row_hash <> s._row_hash", set=values)
     .whenNotMatchedInsert(condition="NOT s._deleted", values=values)
     .execute())
