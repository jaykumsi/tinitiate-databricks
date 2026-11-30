# Databricks notebook source
# MAGIC %md
# MAGIC # Lakebase (managed Postgres) helpers
# MAGIC Requires `%pip install -U databricks-sdk "psycopg[binary]"` in the calling notebook.
# MAGIC
# MAGIC Authentication uses a short-lived **OAuth database credential** generated with the
# MAGIC Databricks SDK for the identity running the job (user or service principal) - no
# MAGIC Postgres password is stored anywhere. That identity needs a Postgres role on the
# MAGIC instance (see `sql/lakebase/01_create_gold_schema.sql`).
# MAGIC
# MAGIC Upsert pattern per Gold table (one Postgres transaction):
# MAGIC 1. `TRUNCATE` staging tables in `hc_gold_stage`
# MAGIC 2. Spark JDBC bulk-append changed rows / deleted keys into staging
# MAGIC 3. `INSERT ... ON CONFLICT (pk) DO UPDATE` + `DELETE ... USING` into `hc_gold`

# COMMAND ----------

import uuid
import psycopg
from databricks.sdk import WorkspaceClient

_ws = WorkspaceClient()


def lakebase_conn_info():
    """Host, user and a fresh OAuth token (valid ~1h, so request one per micro-batch)."""
    host = LAKEBASE_HOST_OVERRIDE or _ws.database.get_database_instance(name=LAKEBASE_INSTANCE).read_write_dns
    token = _ws.database.generate_database_credential(
        request_id=str(uuid.uuid4()), instance_names=[LAKEBASE_INSTANCE]).token
    user = LAKEBASE_USER_OVERRIDE or _ws.current_user.me().user_name
    return {"host": host, "user": user, "password": token, "dbname": LAKEBASE_DATABASE}


def pg_connect(info):
    return psycopg.connect(host=info["host"], port=5432, dbname=info["dbname"], user=info["user"],
                           password=info["password"], sslmode="require", autocommit=False)


def pg_jdbc_options(info):
    return {
        "url": f"jdbc:postgresql://{info['host']}:5432/{info['dbname']}?sslmode=require",
        "user": info["user"], "password": info["password"],
        "driver": "org.postgresql.Driver", "batchsize": "5000",
    }


def run_pg_script(sql_text):
    info = lakebase_conn_info()
    with pg_connect(info) as conn:
        conn.execute(sql_text)
        conn.commit()


def _q(name):
    return '"' + name.replace('"', '""') + '"'


def sync_table_to_lakebase(info, t, upserts, delete_keys, pk):
    """Apply one Gold table's changes to Lakebase. Safe to re-run (idempotent upsert/delete)."""
    cols = [c for c in upserts.columns]
    tgt = f"{LAKEBASE_SCHEMA}.{_q(t)}"
    stg = f"{LAKEBASE_STAGE_SCHEMA}.{_q(t)}"
    stg_del = f"{LAKEBASE_STAGE_SCHEMA}.{_q(t + '__deleted')}"
    col_list = ", ".join(_q(c) for c in cols)
    pk_list = ", ".join(_q(c) for c in pk)

    with pg_connect(info) as conn:
        conn.execute(f"CREATE UNLOGGED TABLE IF NOT EXISTS {stg} (LIKE {tgt})")
        conn.execute(f"CREATE UNLOGGED TABLE IF NOT EXISTS {stg_del} AS SELECT {pk_list} FROM {tgt} WITH NO DATA")
        conn.execute(f"TRUNCATE {stg}, {stg_del}")
        conn.commit()

    jdbc = pg_jdbc_options(info)
    has_upserts = not upserts.isEmpty()
    has_deletes = not delete_keys.isEmpty()
    if has_upserts:
        upserts.write.format("jdbc").options(**jdbc).option("dbtable", f"{LAKEBASE_STAGE_SCHEMA}.{t}").mode("append").save()
    if has_deletes:
        delete_keys.select(*pk).write.format("jdbc").options(**jdbc) \
            .option("dbtable", f"{LAKEBASE_STAGE_SCHEMA}.{t}__deleted").mode("append").save()

    with pg_connect(info) as conn:
        if has_upserts:
            non_pk = [c for c in cols if c not in pk]
            set_clause = ", ".join(f"{_q(c)} = EXCLUDED.{_q(c)}" for c in non_pk)
            conn.execute(f"INSERT INTO {tgt} ({col_list}) SELECT {col_list} FROM {stg} "
                         f"ON CONFLICT ({pk_list}) DO UPDATE SET {set_clause}")
        if has_deletes:
            match = " AND ".join(f"t.{_q(c)} = d.{_q(c)}" for c in pk)
            conn.execute(f"DELETE FROM {tgt} t USING {stg_del} d WHERE {match}")
        conn.commit()
