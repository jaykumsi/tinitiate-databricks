# Databricks notebook source
# MAGIC %md
# MAGIC # 01 (streaming) - SQL Server CDC -> Bronze
# MAGIC
# MAGIC Two interchangeable change sources (widget `cdc_source`):
# MAGIC
# MAGIC | `cdc_source` | How it works | When to use |
# MAGIC |---|---|---|
# MAGIC | `sqlserver_cdc` (default) | Polls `cdc.fn_cdc_get_all_changes_hc_<table>` over JDBC every `poll_seconds`, tracking the last LSN in `ops.cdc_offsets` | No extra infrastructure; latency = poll interval |
# MAGIC | `kafka_debezium` | Structured Streaming from Kafka / Event Hubs topics written by the Debezium SQL Server connector | Sub-second latency, high volume, many consumers |
# MAGIC
# MAGIC Both write the **same Bronze rows** as the batch job (`_op` = INSERT / UPDATE / DELETE /
# MAGIC SNAPSHOT, `_lsn` for ordering), so Silver/Gold do not care where a change came from.
# MAGIC
# MAGIC `run_mode = batch` makes the poller do a single pass and stop (handy for catch-up runs).
# MAGIC
# MAGIC > Do the initial full load with `01_bronze_batch_jdbc` first, then start this with
# MAGIC > `start_from = latest`.

# COMMAND ----------

# MAGIC %run ./common/config

# COMMAND ----------

# MAGIC %run ./common/medallion_lib

# COMMAND ----------

import time

dbutils.widgets.dropdown("cdc_source", "sqlserver_cdc", ["sqlserver_cdc", "kafka_debezium"], "CDC source")
dbutils.widgets.dropdown("start_from", "latest", ["latest", "earliest"], "Start position when no offset is stored")
dbutils.widgets.text("poll_seconds", "15", "Poll interval (sqlserver_cdc)")
dbutils.widgets.text("kafka_topic_prefix", "hcoltp.HealthcareOLTP.hc", "Debezium topic prefix (<prefix>.<table>)")

CDC_SOURCE = dbutils.widgets.get("cdc_source")
START_FROM = dbutils.widgets.get("start_from")
POLL_SECONDS = int(dbutils.widgets.get("poll_seconds"))
TOPIC_PREFIX = dbutils.widgets.get("kafka_topic_prefix")

# COMMAND ----------

# MAGIC %md ## Option A - poll SQL Server CDC change tables

# COMMAND ----------

OP_CODES = "CASE __$operation WHEN 1 THEN 'DELETE' WHEN 2 THEN 'INSERT' WHEN 4 THEN 'UPDATE' END"
# start_lsn (10 bytes) + seqval (10 bytes) as fixed-width hex -> sortable string
LSN_EXPR = "CONVERT(varchar(22), __$start_lsn, 1) + RIGHT(CONVERT(varchar(22), __$seqval, 1), 20)"


def current_max_lsn():
    return read_sqlserver("SELECT CONVERT(varchar(22), sys.fn_cdc_get_max_lsn(), 1) AS lsn").first().lsn


def poll_table(t, to_lsn, batch_id):
    capture_instance = f"{SQLSERVER_SCHEMA}_{t}"
    last_lsn = get_control(f"{OPS}.cdc_offsets", t, "last_lsn")   # stored as 0x + 20 hex digits
    if last_lsn is None and START_FROM == "latest":
        set_control(f"{OPS}.cdc_offsets", t, {"last_lsn": to_lsn, "rows_loaded": 0})
        return 0
    if last_lsn is not None and last_lsn >= to_lsn:
        return 0
    from_lsn = (f"sys.fn_cdc_increment_lsn({last_lsn})" if last_lsn
                else f"sys.fn_cdc_get_min_lsn('{capture_instance}')")
    query = (f"SELECT {OP_CODES} AS _op, {LSN_EXPR} AS _lsn_full, {', '.join(source_cols(t))} "
             f"FROM cdc.fn_cdc_get_all_changes_{capture_instance}({from_lsn}, {to_lsn}, N'all')")
    changes = read_sqlserver(query)
    typed = changes.select(*[F.col(f.name).cast(f.dataType).alias(f.name) for f in source_schema(t)],
                           "_op", "_lsn_full")
    df = add_bronze_meta(typed, op=None, op_col="_op", lsn_col="_lsn_full",
                         ingest_mode="stream_sqlserver_cdc", batch_id=batch_id).cache()
    n = df.count()
    if n:
        append_bronze(t, df)
    df.unpersist()
    set_control(f"{OPS}.cdc_offsets", t, {"last_lsn": to_lsn, "rows_loaded": n})
    return n


def run_cdc_poller():
    while True:
        cycle_start = time.time()
        to_lsn = current_max_lsn()
        batch_id = f"cdc-{to_lsn}"
        counts = {}
        for t in SOURCE_TABLES:
            try:
                counts[t] = poll_table(t, to_lsn, batch_id)
            except Exception as e:  # e.g. LSN fell outside CDC retention -> re-run batch load
                raise RuntimeError(f"CDC poll failed for {t}: {e}") from e
        changed = {k: v for k, v in counts.items() if v}
        print(f"{datetime.now(timezone.utc):%H:%M:%S} lsn={to_lsn} changes={changed or 'none'}")
        if RUN_MODE == "batch":
            break
        time.sleep(max(0, POLL_SECONDS - (time.time() - cycle_start)))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Option B - Debezium on Kafka / Event Hubs
# MAGIC Debezium SQL Server connector settings this parser expects:
# MAGIC ```
# MAGIC topic.prefix=hcoltp
# MAGIC table.include.list=hc.*
# MAGIC value.converter=org.apache.kafka.connect.json.JsonConverter
# MAGIC value.converter.schemas.enable=false
# MAGIC time.precision.mode=connect        # timestamps as epoch millis, dates as epoch days
# MAGIC decimal.handling.mode=string
# MAGIC ```
# MAGIC Secrets: `kafka-bootstrap-servers` (+ `kafka-sasl-jaas-config` for Event Hubs / Confluent Cloud).

# COMMAND ----------

DEBEZIUM_OPS = {"c": "INSERT", "u": "UPDATE", "d": "DELETE", "r": "SNAPSHOT"}


def kafka_options(topic):
    opts = {
        "kafka.bootstrap.servers": dbutils.secrets.get(SECRET_SCOPE, "kafka-bootstrap-servers"),
        "subscribe": topic,
        "startingOffsets": "earliest" if START_FROM == "earliest" else "latest",
        "failOnDataLoss": "false",
    }
    if _secret_exists("kafka-sasl-jaas-config"):
        opts.update({
            "kafka.security.protocol": "SASL_SSL",
            "kafka.sasl.mechanism": "PLAIN",
            "kafka.sasl.jaas.config": dbutils.secrets.get(SECRET_SCOPE, "kafka-sasl-jaas-config"),
        })
    return opts


def _cast_debezium(field, m):
    """Debezium (time.precision.mode=connect) -> Spark types. All values arrive as strings."""
    v = m[field.name]
    if isinstance(field.dataType, T.TimestampType):
        return F.timestamp_millis(v.cast("bigint"))
    if isinstance(field.dataType, T.DateType):
        return F.date_add(F.lit("1970-01-01").cast("date"), v.cast("int"))
    return v.cast(field.dataType)


def start_debezium_stream(t):
    envelope = "before MAP<STRING,STRING>, after MAP<STRING,STRING>, op STRING, source MAP<STRING,STRING>"
    raw = (spark.readStream.format("kafka").options(**kafka_options(f"{TOPIC_PREFIX}.{t}")).load()
                .filter(F.col("value").isNotNull())                     # skip tombstones
                .select(F.from_json(F.col("value").cast("string"), envelope).alias("e"))
                .filter(F.col("e.op").isNotNull()))
    row = F.when(F.col("e.op") == "d", F.col("e.before")).otherwise(F.col("e.after"))
    op = F.element_at(F.create_map(*[x for kv in DEBEZIUM_OPS.items() for x in map(F.lit, kv)]), F.col("e.op"))
    lsn = F.concat(F.lit("0x"),
                   F.upper(F.regexp_replace(F.col("e.source")["change_lsn"], ":", "")),
                   F.lpad(F.coalesce(F.col("e.source")["event_serial_no"], F.lit("0")), 20, "0"))
    parsed = raw.select(row.alias("m"), op.alias("_op_cdc"), lsn.alias("_lsn_cdc"))
    typed = parsed.select(*[_cast_debezium(f, F.col("m")).alias(f.name) for f in source_schema(t)],
                          "_op_cdc", "_lsn_cdc")
    bronze = add_bronze_meta(typed, op=None, op_col="_op_cdc", lsn_col="_lsn_cdc",
                             ingest_mode="stream_debezium", batch_id="kafka")
    writer = (bronze.select(*source_cols(t), *BRONZE_META_COLS).writeStream
                    .option("checkpointLocation", checkpoint(f"bronze_debezium_{t}"))
                    .queryName(f"bronze_{t}"))
    return stream_trigger(writer).toTable(bronze_table(t))

# COMMAND ----------

if CDC_SOURCE == "sqlserver_cdc":
    run_cdc_poller()
else:
    await_queries([start_debezium_stream(t) for t in SOURCE_TABLES])
