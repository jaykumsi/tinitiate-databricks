# Databricks notebook source
# MAGIC %md
# MAGIC # Config - Healthcare Lakebase Medallion
# MAGIC Shared settings loaded by every pipeline notebook with `%run ./common/config`.
# MAGIC
# MAGIC * Unity Catalog (Delta): `<catalog>.bronze | silver | ops`
# MAGIC * Source: SQL Server database `HealthcareOLTP`, schema `hc`
# MAGIC * Gold layer: Databricks **Lakebase** (managed Postgres), schema `hc_gold` - Gold is stored only here
# MAGIC
# MAGIC All values can be overridden by job parameters (widgets of the same name).

# COMMAND ----------

dbutils.widgets.text("catalog", "healthcare", "UC catalog")
dbutils.widgets.text("secret_scope", "healthcare", "Secret scope")
dbutils.widgets.text("lakebase_instance", "hc-lakebase", "Lakebase instance name")
dbutils.widgets.text("lakebase_database", "databricks_postgres", "Lakebase database")
dbutils.widgets.text("lakebase_host", "", "Lakebase host override (optional)")
dbutils.widgets.text("lakebase_user", "", "Lakebase user override (optional)")
dbutils.widgets.dropdown("run_mode", "batch", ["batch", "streaming"], "Run mode")
dbutils.widgets.dropdown("source_system", "sqlserver", ["sqlserver", "demo"], "Source system")

CATALOG = dbutils.widgets.get("catalog")
SECRET_SCOPE = dbutils.widgets.get("secret_scope")
LAKEBASE_INSTANCE = dbutils.widgets.get("lakebase_instance")
LAKEBASE_DATABASE = dbutils.widgets.get("lakebase_database")
LAKEBASE_HOST_OVERRIDE = dbutils.widgets.get("lakebase_host").strip()
LAKEBASE_USER_OVERRIDE = dbutils.widgets.get("lakebase_user").strip()
RUN_MODE = dbutils.widgets.get("run_mode")       # batch -> trigger(availableNow) ; streaming -> processingTime
# sqlserver = the real SQL Server (JDBC / CDC). demo = Delta tables in <catalog>.demo_source that stand in
# for SQL Server (seeded and changed by 00_demo_source), so the pipeline runs with no external database.
SOURCE_SYSTEM = dbutils.widgets.get("source_system")

STREAM_TRIGGER_INTERVAL = "30 seconds"
SQLSERVER_SCHEMA = "hc"
LAKEBASE_SCHEMA = "hc_gold"
LAKEBASE_STAGE_SCHEMA = "hc_gold_stage"

BRONZE, SILVER, OPS = (f"{CATALOG}.{s}" for s in ("bronze", "silver", "ops"))
DEMO_SOURCE = f"{CATALOG}.demo_source"
CHECKPOINT_ROOT = f"/Volumes/{CATALOG}/ops/checkpoints"

# Keep timestamps in UTC end to end (SQL Server modified_at is SYSUTCDATETIME()).
spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Source data model (SQL Server `hc` schema)
# MAGIC `pk` = primary key, `scd` = history type applied in Silver (1 = overwrite, 2 = keep history).
# MAGIC Changing a table's `scd` after Silver exists: stop the streaming job and run `00_setup` -
# MAGIC it detects the mismatch and rebuilds that Silver table from Bronze automatically.

# COMMAND ----------

SOURCE_TABLES = {
    "payers": {
        "pk": ["payer_id"], "scd": 1,
        "schema": "payer_id INT, payer_name STRING, payer_type STRING, modified_at TIMESTAMP",
    },
    "facilities": {
        "pk": ["facility_id"], "scd": 1,
        "schema": "facility_id INT, facility_name STRING, facility_type STRING, city STRING, state STRING, "
                  "bed_count INT, modified_at TIMESTAMP",
    },
    "providers": {
        "pk": ["provider_id"], "scd": 1,
        "schema": "provider_id INT, npi STRING, first_name STRING, last_name STRING, specialty STRING, "
                  "facility_id INT, is_active BOOLEAN, modified_at TIMESTAMP",
    },
    "patients": {
        "pk": ["patient_id"], "scd": 2,
        "schema": "patient_id INT, mrn STRING, first_name STRING, last_name STRING, date_of_birth DATE, "
                  "gender STRING, address_line STRING, city STRING, state STRING, zip_code STRING, phone STRING, "
                  "email STRING, payer_id INT, member_id STRING, modified_at TIMESTAMP",
    },
    "encounters": {
        "pk": ["encounter_id"], "scd": 2,     # history: status, discharge, provider changes
        "schema": "encounter_id INT, patient_id INT, provider_id INT, facility_id INT, encounter_type STRING, "
                  "admit_ts TIMESTAMP, discharge_ts TIMESTAMP, discharge_disposition STRING, status STRING, "
                  "modified_at TIMESTAMP",
    },
    "diagnoses": {
        "pk": ["diagnosis_id"], "scd": 1,
        "schema": "diagnosis_id INT, encounter_id INT, icd10_code STRING, description STRING, is_primary BOOLEAN, "
                  "modified_at TIMESTAMP",
    },
    "procedures": {
        "pk": ["procedure_id"], "scd": 1,
        "schema": "procedure_id INT, encounter_id INT, cpt_code STRING, description STRING, performed_ts TIMESTAMP, "
                  "modified_at TIMESTAMP",
    },
    "prescriptions": {
        "pk": ["prescription_id"], "scd": 1,
        "schema": "prescription_id INT, encounter_id INT, patient_id INT, ndc_code STRING, drug_name STRING, "
                  "dose STRING, frequency STRING, start_date DATE, end_date DATE, modified_at TIMESTAMP",
    },
    "lab_results": {
        "pk": ["lab_result_id"], "scd": 1,
        "schema": "lab_result_id INT, encounter_id INT, patient_id INT, loinc_code STRING, test_name STRING, "
                  "result_value DECIMAL(10,2), unit STRING, ref_low DECIMAL(10,2), ref_high DECIMAL(10,2), "
                  "result_ts TIMESTAMP, modified_at TIMESTAMP",
    },
    "claims": {
        "pk": ["claim_id"], "scd": 2,         # history: SUBMITTED -> PAID / DENIED adjudication trail
        "schema": "claim_id INT, encounter_id INT, patient_id INT, payer_id INT, claim_status STRING, "
                  "billed_amount DECIMAL(12,2), allowed_amount DECIMAL(12,2), paid_amount DECIMAL(12,2), "
                  "submitted_date DATE, paid_date DATE, denial_reason STRING, modified_at TIMESTAMP",
    },
}

# Columns added to every Bronze row
#   _op          INSERT | UPDATE | DELETE | UPSERT (batch extract) | SNAPSHOT (Debezium initial read)
#   _source_ts   change ordering timestamp (source modified_at, UTC)
#   _lsn         SQL Server LSN + seqval (hex) for CDC rows - tie breaker; NULL for batch rows
BRONZE_META_SCHEMA = ("_op STRING, _source_ts TIMESTAMP, _lsn STRING, _ingest_ts TIMESTAMP, "
                      "_ingest_mode STRING, _batch_id STRING")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver rules: cleansing (column -> SQL expression) and data quality (rule -> SQL predicate)
# MAGIC Rows failing any DQ rule are written to `ops.dq_quarantine` instead of Silver.

# COMMAND ----------

CLEANSE_RULES = {
    "patients": {
        "first_name": "initcap(trim(first_name))",
        "last_name": "initcap(trim(last_name))",
        "gender": "CASE WHEN upper(trim(gender)) IN ('M','MALE') THEN 'M' "
                  "WHEN upper(trim(gender)) IN ('F','FEMALE') THEN 'F' ELSE 'U' END",
        "state": "upper(trim(state))",
        "zip_code": "substring(regexp_replace(zip_code, '[^0-9]', ''), 1, 5)",
        "phone": "regexp_replace(phone, '[^0-9]', '')",
        "email": "lower(trim(email))",
    },
    "providers": {
        "first_name": "initcap(trim(first_name))",
        "last_name": "initcap(trim(last_name))",
        "npi": "trim(npi)",
    },
    "facilities": {"state": "upper(trim(state))"},
    "encounters": {
        "encounter_type": "upper(trim(encounter_type))",
        "status": "upper(trim(status))",
        "discharge_disposition": "upper(trim(discharge_disposition))",
    },
    "diagnoses": {"icd10_code": "upper(trim(icd10_code))"},
    "procedures": {"cpt_code": "trim(cpt_code)"},
    "claims": {"claim_status": "upper(trim(claim_status))"},
    "lab_results": {"unit": "trim(unit)"},
}

DQ_RULES = {
    "patients": {
        "mrn_present": "mrn IS NOT NULL",
        "dob_valid": "date_of_birth BETWEEN DATE'1900-01-01' AND current_date()",
    },
    "providers": {"npi_10_digits": "npi RLIKE '^[0-9]{10}$'"},
    "encounters": {
        "admit_present": "admit_ts IS NOT NULL",
        "discharge_after_admit": "discharge_ts IS NULL OR discharge_ts >= admit_ts",
        "valid_type": "encounter_type IN ('INPATIENT','OUTPATIENT','EMERGENCY','TELEHEALTH')",
    },
    "claims": {
        "billed_non_negative": "billed_amount >= 0",
        "paid_le_billed": "paid_amount IS NULL OR paid_amount <= billed_amount",
    },
    "lab_results": {"value_present": "result_value IS NOT NULL"},
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold model (star schema, stored in Lakebase `hc_gold`) - see `common/gold_models` for the SQL
# MAGIC * `pk`: primary key of the Lakebase table
# MAGIC * `key_col`: column used for incremental (keyed) recompute
# MAGIC * `triggers`: Silver table -> column whose changed values identify Gold rows to recompute
# MAGIC   (a plain name filters Gold on `key_col`; a `(silver_col, gold_col)` pair filters on `gold_col`)
# MAGIC * `full_refresh`: recompute the whole table whenever any trigger table changes (aggregates)

# COMMAND ----------

GOLD_TABLES = {
    "dim_date":        {"pk": ["date_key"], "static": True},
    "dim_payer":       {"pk": ["payer_id"], "key_col": "payer_id", "triggers": {"payers": "payer_id"}},
    "dim_facility":    {"pk": ["facility_id"], "key_col": "facility_id", "triggers": {"facilities": "facility_id"}},
    "dim_provider":    {"pk": ["provider_id"], "key_col": "provider_id", "triggers": {"providers": "provider_id"}},
    "dim_patient":     {"pk": ["patient_sk"], "key_col": "patient_id", "triggers": {"patients": "patient_id"}},
    "fact_encounter":  {"pk": ["encounter_id"], "key_col": "encounter_id",
                        "triggers": {"encounters": "encounter_id", "diagnoses": "encounter_id",
                                     "procedures": "encounter_id", "claims": "encounter_id",
                                     # (silver column, gold column): patient changes re-resolve patient_sk
                                     "patients": ("patient_id", "patient_id")}},
    "fact_claim":      {"pk": ["claim_id"], "key_col": "claim_id", "triggers": {"claims": "claim_id"}},
    "fact_lab_result": {"pk": ["lab_result_id"], "key_col": "lab_result_id", "triggers": {"lab_results": "lab_result_id"}},
    "fact_prescription": {"pk": ["prescription_id"], "key_col": "prescription_id",
                          "triggers": {"prescriptions": "prescription_id"}},
    "agg_daily_census":         {"pk": ["census_date", "facility_id"], "full_refresh": True,
                                 "triggers": {"encounters": None}},
    "agg_readmissions_monthly": {"pk": ["discharge_month", "facility_id"], "full_refresh": True,
                                 "triggers": {"encounters": None}},
    "agg_payer_claims_monthly": {"pk": ["payer_id", "claim_month"], "full_refresh": True,
                                 "triggers": {"claims": None}},
}

# COMMAND ----------

# Connection helpers ----------------------------------------------------------------

def sqlserver_jdbc_options():
    """JDBC options for the SQL Server source. Values come from the secret scope."""
    host = dbutils.secrets.get(SECRET_SCOPE, "sqlserver-host")
    port = dbutils.secrets.get(SECRET_SCOPE, "sqlserver-port") if _secret_exists("sqlserver-port") else "1433"
    database = dbutils.secrets.get(SECRET_SCOPE, "sqlserver-database")
    return {
        "url": f"jdbc:sqlserver://{host}:{port};databaseName={database};encrypt=true;trustServerCertificate=true",
        "user": dbutils.secrets.get(SECRET_SCOPE, "sqlserver-user"),
        "password": dbutils.secrets.get(SECRET_SCOPE, "sqlserver-password"),
        "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
    }


def _secret_exists(key):
    try:
        return key in [s.key for s in dbutils.secrets.list(SECRET_SCOPE)]
    except Exception:
        return False


def read_sqlserver(query):
    """Run a SELECT on SQL Server and return a Spark DataFrame."""
    return spark.read.format("jdbc").options(**sqlserver_jdbc_options()).option("query", query).load()


def checkpoint(name):
    return f"{CHECKPOINT_ROOT}/{name}"


def stream_trigger(writer):
    """Same code, two behaviours: batch = process everything available then stop."""
    if RUN_MODE == "batch":
        return writer.trigger(availableNow=True)
    return writer.trigger(processingTime=STREAM_TRIGGER_INTERVAL)


def await_queries(queries):
    if RUN_MODE == "batch":
        for q in queries:
            q.awaitTermination()
    else:
        spark.streams.awaitAnyTermination()   # job fails (and retries) if any stream fails
    for q in queries:
        if q.exception():
            raise q.exception()


print(f"catalog={CATALOG} run_mode={RUN_MODE} lakebase={LAKEBASE_INSTANCE}/{LAKEBASE_DATABASE}")
