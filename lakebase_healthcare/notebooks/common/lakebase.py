# Databricks notebook source
# MAGIC %md
# MAGIC # Lakebase (managed Postgres) helpers - the Gold layer lives here
# MAGIC Requires `%pip install -U databricks-sdk "psycopg[binary]"` in the calling notebook.
# MAGIC
# MAGIC Authentication uses a short-lived **OAuth database credential** generated with the
# MAGIC Databricks SDK for the identity running the job (user or service principal) - no
# MAGIC Postgres password is stored anywhere. That identity needs a Postgres role on the
# MAGIC instance (see `sql/lakebase/01_create_gold_schema.sql`).
# MAGIC
# MAGIC Gold is stored **only** in Lakebase (`hc_gold`); there is no Delta copy. Each Gold table
# MAGIC is written with this pattern (one Postgres transaction per table):
# MAGIC 1. `TRUNCATE` the table's staging tables in `hc_gold_stage`
# MAGIC 2. the recomputed rows (and, for keyed syncs, the keys) are streamed into staging with Postgres
# MAGIC    `COPY ... FROM STDIN` (works on serverless, which does not allow Spark JDBC writes)
# MAGIC 3. `INSERT ... ON CONFLICT (pk) DO UPDATE ... WHERE _row_hash changed` and
# MAGIC    `DELETE` of rows the model no longer produces

# COMMAND ----------

import uuid
import psycopg
from databricks.sdk import WorkspaceClient

def lakebase_conn_info():
    """Host, user and a fresh OAuth token (valid ~1h, so long-running streams request one per micro-batch).
    The client is created per call on purpose: a cached WorkspaceClient holds a thread lock, which
    Spark Connect (serverless) cannot pickle into a foreachBatch function that references it."""
    ws = WorkspaceClient()
    host = LAKEBASE_HOST_OVERRIDE or ws.database.get_database_instance(name=LAKEBASE_INSTANCE).read_write_dns
    token = ws.database.generate_database_credential(
        request_id=str(uuid.uuid4()), instance_names=[LAKEBASE_INSTANCE]).token
    user = LAKEBASE_USER_OVERRIDE or ws.current_user.me().user_name
    return {"host": host, "user": user, "password": token, "dbname": LAKEBASE_DATABASE}


def pg_connect(info):
    return psycopg.connect(host=info["host"], port=5432, dbname=info["dbname"], user=info["user"],
                           password=info["password"], sslmode="require", autocommit=False)


def copy_df_to_pg(info, df, table_sql):
    """Stream a DataFrame into a Postgres table with COPY. toLocalIterator pulls one partition
    at a time to the driver, so memory stays bounded. Returns the number of rows copied."""
    cols = ", ".join(_q(c) for c in df.columns)
    n = 0
    with pg_connect(info) as conn:
        with conn.cursor() as cur:
            with cur.copy(f"COPY {table_sql} ({cols}) FROM STDIN") as cp:
                for row in df.toLocalIterator():
                    cp.write_row(tuple(row))
                    n += 1
        conn.commit()
    return n


def run_pg_script(sql_text):
    info = lakebase_conn_info()
    with pg_connect(info) as conn:
        conn.execute(sql_text)
        conn.commit()


def pg_query(info, sql_text):
    with pg_connect(info) as conn:
        return conn.execute(sql_text).fetchall()


def _q(name):
    return '"' + name.replace('"', '""') + '"'


def gold_pg_table(t):
    return f"{LAKEBASE_SCHEMA}.{_q(t)}"


def sync_gold_to_lakebase(info, t, rows, pk, keys=None, key_col=None, delete_missing=True):
    """
    Write one Gold table into Lakebase. Idempotent: safe to re-run with the same input.

    rows  : the Gold model output (with _row_hash), already limited to `keys` for a keyed sync
    keys  : None -> full sync. `rows` is the whole table; Postgres rows not in `rows` are deleted.
            DataFrame with one column `key_col` -> keyed sync. Only rows whose key_col is in `keys`
            are touched; with delete_missing, those not produced by the model any more are deleted.
    Updates fire only when _row_hash differs, so unchanged rows are never rewritten.
    """
    cols = rows.columns
    tgt = gold_pg_table(t)
    stg = f"{LAKEBASE_STAGE_SCHEMA}.{_q(t)}"
    keys_name = f"{t}__keys_{key_col}" if keys is not None else None
    stg_keys = f"{LAKEBASE_STAGE_SCHEMA}.{_q(keys_name)}" if keys_name else None
    do_key_deletes = keys is not None and delete_missing

    # Staging is rebuilt every time, so it always matches the current target table's columns.
    with pg_connect(info) as conn:
        conn.execute(f"DROP TABLE IF EXISTS {stg}")
        conn.execute(f"CREATE UNLOGGED TABLE {stg} (LIKE {tgt})")
        if do_key_deletes:
            conn.execute(f"DROP TABLE IF EXISTS {stg_keys}")
            conn.execute(f"CREATE UNLOGGED TABLE {stg_keys} AS SELECT {_q(key_col)} FROM {tgt} WITH NO DATA")
        conn.commit()

    has_rows = copy_df_to_pg(info, rows, stg) > 0
    if do_key_deletes:
        copy_df_to_pg(info, keys.select(key_col).distinct(), stg_keys)

    now_utc = "(now() AT TIME ZONE 'UTC')"
    col_list = ", ".join(_q(c) for c in cols)
    pk_list = ", ".join(_q(c) for c in pk)
    pk_match = " AND ".join(f"s.{_q(c)} = t.{_q(c)}" for c in pk)
    with pg_connect(info) as conn:
        if has_rows:
            non_pk = [c for c in cols if c not in pk]
            set_clause = ", ".join([f"{_q(c)} = EXCLUDED.{_q(c)}" for c in non_pk]
                                   + [f"_gold_updated_at = {now_utc}"])
            conn.execute(f"INSERT INTO {tgt} AS t ({col_list}, _gold_updated_at) "
                         f"SELECT {col_list}, {now_utc} FROM {stg} "
                         f"ON CONFLICT ({pk_list}) DO UPDATE SET {set_clause} "
                         f"WHERE t._row_hash IS DISTINCT FROM EXCLUDED._row_hash")
        if keys is None:
            conn.execute(f"DELETE FROM {tgt} t WHERE NOT EXISTS (SELECT 1 FROM {stg} s WHERE {pk_match})")
        elif do_key_deletes:
            conn.execute(f"DELETE FROM {tgt} t USING {stg_keys} k WHERE t.{_q(key_col)} = k.{_q(key_col)} "
                         f"AND NOT EXISTS (SELECT 1 FROM {stg} s WHERE {pk_match})")
        conn.commit()
