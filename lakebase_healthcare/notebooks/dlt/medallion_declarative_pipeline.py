# Databricks notebook source
# MAGIC %md
# MAGIC # (Alternative) Lakeflow Declarative Pipeline - Silver & Gold
# MAGIC
# MAGIC The same medallion flow expressed declaratively. Databricks manages checkpoints, retries,
# MAGIC CDC ordering (`apply_changes`), SCD2 history and data-quality expectations for you.
# MAGIC
# MAGIC * Input: the Bronze tables filled by `01_bronze_batch_jdbc` / `01_bronze_stream_cdc`
# MAGIC * Pipeline settings:
# MAGIC   * Default catalog `healthcare`, default schema **`hc_dlt`** (a pipeline must own its tables,
# MAGIC     so it cannot write into the `silver`/`gold` schemas used by the notebooks)
# MAGIC   * Configuration: `hc.catalog = healthcare`
# MAGIC   * Mode: **Triggered** = batch, **Continuous** = streaming
# MAGIC * Getting Gold into Lakebase: create *synced tables* from the `gold_*` tables.
# MAGIC   Note that this alternative keeps a Delta copy of Gold in `hc_dlt` as well; the main
# MAGIC   notebook flow (`03_gold`) stores Gold only in Lakebase.
# MAGIC
# MAGIC Newer runtimes call `apply_changes` `create_auto_cdc_flow` - both names work.

# COMMAND ----------

import dlt
from pyspark.sql import functions as F

CATALOG = spark.conf.get("hc.catalog", "healthcare")

TABLES = {  # table -> (primary key, SCD type)
    "payers": ("payer_id", 1), "facilities": ("facility_id", 1), "providers": ("provider_id", 1),
    "patients": ("patient_id", 2), "encounters": ("encounter_id", 2), "diagnoses": ("diagnosis_id", 1),
    "procedures": ("procedure_id", 1), "prescriptions": ("prescription_id", 1),
    "lab_results": ("lab_result_id", 1), "claims": ("claim_id", 2),
}
EXPECTATIONS = {
    "patients": {"mrn_present": "mrn IS NOT NULL",
                 "dob_valid": "date_of_birth BETWEEN DATE'1900-01-01' AND current_date()"},
    "providers": {"npi_10_digits": "npi RLIKE '^[0-9]{10}$'"},
    "encounters": {"discharge_after_admit": "discharge_ts IS NULL OR discharge_ts >= admit_ts"},
    "claims": {"paid_le_billed": "paid_amount IS NULL OR paid_amount <= billed_amount"},
    "lab_results": {"value_present": "result_value IS NOT NULL"},
}
CLEANSE = {
    "patients": {"first_name": "initcap(trim(first_name))", "last_name": "initcap(trim(last_name))",
                 "gender": "CASE WHEN upper(trim(gender)) IN ('M','MALE') THEN 'M' "
                           "WHEN upper(trim(gender)) IN ('F','FEMALE') THEN 'F' ELSE 'U' END",
                 "state": "upper(trim(state))", "zip_code": "substring(regexp_replace(zip_code,'[^0-9]',''),1,5)"},
    "diagnoses": {"icd10_code": "upper(trim(icd10_code))"},
    "encounters": {"encounter_type": "upper(trim(encounter_type))", "status": "upper(trim(status))"},
    "claims": {"claim_status": "upper(trim(claim_status))"},
}
META = ["_op", "_source_ts", "_lsn", "_ingest_ts", "_ingest_mode", "_batch_id"]

# COMMAND ----------

def define_silver(t, pk, scd):
    rules = {k: f"_op = 'DELETE' OR ({v})" for k, v in EXPECTATIONS.get(t, {}).items()}

    @dlt.view(name=f"bronze_{t}_clean")
    @dlt.expect_all_or_drop(rules)
    def clean():
        df = spark.readStream.table(f"{CATALOG}.bronze.{t}")
        for c, expr in CLEANSE.get(t, {}).items():
            df = df.withColumn(c, F.expr(expr))
        return df

    dlt.create_streaming_table(f"silver_{t}", comment=f"Silver {t} (SCD{scd})")
    dlt.apply_changes(
        target=f"silver_{t}",
        source=f"bronze_{t}_clean",
        keys=[pk],
        sequence_by=F.struct("_source_ts", F.coalesce("_lsn", F.lit("")).alias("_lsn")),
        apply_as_deletes=F.expr("_op = 'DELETE'"),
        except_column_list=META,
        stored_as_scd_type=scd,
        **({"track_history_except_column_list": ["modified_at"]} if scd == 2 else {}),
    )


for _t, (_pk, _scd) in TABLES.items():
    define_silver(_t, _pk, _scd)

# COMMAND ----------

# Gold - materialized views (incrementally refreshed by the engine where possible)
# SCD2 Silver tables (patients, encounters, claims) keep every version: read `__END_AT IS NULL` for current rows.

@dlt.table(name="gold_dim_patient", comment="Patient dimension, SCD2")
def gold_dim_patient():
    return spark.sql("""
        -- __START_AT / __END_AT have the type of sequence_by (a struct here)
        SELECT xxhash64(patient_id, __START_AT._source_ts) AS patient_sk, patient_id, mrn, first_name, last_name,
               date_of_birth, gender, city, state, zip_code, payer_id,
               __START_AT._source_ts AS effective_from, __END_AT._source_ts AS effective_to,
               __END_AT IS NULL AS is_current
        FROM silver_patients""")


@dlt.table(name="gold_fact_encounter", comment="One row per encounter")
def gold_fact_encounter():
    return spark.sql("""
        WITH dx AS (SELECT encounter_id, count(*) AS diagnosis_count,
                           max(CASE WHEN is_primary THEN icd10_code END) AS primary_icd10_code
                    FROM silver_diagnoses GROUP BY encounter_id),
             cl AS (SELECT encounter_id, sum(billed_amount) AS total_billed_amount, sum(paid_amount) AS total_paid_amount
                    FROM silver_claims WHERE __END_AT IS NULL GROUP BY encounter_id)
        SELECT e.encounter_id, e.patient_id, e.provider_id, e.facility_id, e.encounter_type, e.status,
               e.admit_ts, e.discharge_ts, datediff(e.discharge_ts, e.admit_ts) AS length_of_stay_days,
               coalesce(dx.diagnosis_count, 0) AS diagnosis_count, dx.primary_icd10_code,
               coalesce(cl.total_billed_amount, 0) AS total_billed_amount,
               coalesce(cl.total_paid_amount, 0) AS total_paid_amount
        FROM (SELECT * FROM silver_encounters WHERE __END_AT IS NULL) e
        LEFT JOIN dx USING (encounter_id) LEFT JOIN cl USING (encounter_id)""")


@dlt.table(name="gold_agg_payer_claims_monthly")
def gold_agg_payer_claims_monthly():
    return spark.sql("""
        SELECT payer_id, CAST(date_trunc('MONTH', submitted_date) AS DATE) AS claim_month,
               count(*) AS claim_count, sum(billed_amount) AS total_billed_amount,
               sum(paid_amount) AS total_paid_amount,
               round(count_if(claim_status = 'DENIED') / count(*), 4) AS denial_rate
        FROM silver_claims WHERE __END_AT IS NULL GROUP BY 1, 2""")

# Add the remaining models from notebooks/common/gold_models.py the same way.
