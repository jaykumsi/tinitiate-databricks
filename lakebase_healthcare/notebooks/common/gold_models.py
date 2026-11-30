# Databricks notebook source
# MAGIC %md
# MAGIC # Gold models (star schema)
# MAGIC Each model is a plain SQL definition over **Silver**. The Gold job either syncs the whole
# MAGIC result (`merge_gold(t, df)`) or only the keys touched by a micro-batch
# MAGIC (`merge_gold(t, df, keys)`) - the definition is the same in both cases.
# MAGIC
# MAGIC ```
# MAGIC              dim_date   dim_payer   dim_facility   dim_provider   dim_patient (SCD2)
# MAGIC                  \          |            |              |              /
# MAGIC   fact_encounter, fact_claim, fact_lab_result, fact_prescription
# MAGIC   agg_daily_census, agg_readmissions_monthly, agg_payer_claims_monthly
# MAGIC ```

# COMMAND ----------

GOLD_SQL = {
    "dim_date": """
        SELECT CAST(date_format(d, 'yyyyMMdd') AS INT) AS date_key,
               d AS full_date, year(d) AS year, quarter(d) AS quarter, month(d) AS month,
               date_format(d, 'MMMM') AS month_name, dayofmonth(d) AS day_of_month,
               dayofweek(d) AS day_of_week, date_format(d, 'EEEE') AS day_name,
               dayofweek(d) IN (1, 7) AS is_weekend
        FROM (SELECT explode(sequence(DATE'2015-01-01', DATE'2035-12-31', INTERVAL 1 DAY)) AS d)
    """,
    "dim_payer": "SELECT payer_id, payer_name, payer_type FROM {cur_payers} payers",
    "dim_facility": """
        SELECT facility_id, facility_name, facility_type, city, state, bed_count FROM {cur_facilities} facilities
    """,
    "dim_provider": """
        SELECT provider_id, npi, concat_ws(' ', first_name, last_name) AS provider_name,
               specialty, facility_id, is_active
        FROM {cur_providers} providers
    """,
    # Models read {cur_<table>} (current version of each key). dim_patient and the patient_sk
    # lookup read {silver}.patients on purpose: they need the full version history.
    # SCD2: one row per patient version. Surrogate key is deterministic so rebuilds are stable.
    # Direct identifiers (phone, email, street address) stay in Silver - Gold is for analytics/serving.
    "dim_patient": """
        SELECT xxhash64(patient_id, effective_from) AS patient_sk, patient_id, mrn,
               first_name, last_name, concat_ws(' ', first_name, last_name) AS full_name,
               date_of_birth, gender, city, state, zip_code, payer_id, member_id,
               effective_from, effective_to, is_current
        FROM {silver}.patients
    """,
    "fact_encounter": """
        WITH dx AS (SELECT encounter_id, count(*) AS diagnosis_count,
                           max(CASE WHEN is_primary THEN icd10_code END) AS primary_icd10_code
                    FROM {cur_diagnoses} diagnoses GROUP BY encounter_id),
             px AS (SELECT encounter_id, count(*) AS procedure_count FROM {cur_procedures} procedures GROUP BY encounter_id),
             cl AS (SELECT encounter_id, sum(billed_amount) AS total_billed_amount,
                           sum(paid_amount) AS total_paid_amount
                    FROM {cur_claims} claims GROUP BY encounter_id)
        SELECT e.encounter_id,
               CASE WHEN p.patient_id IS NOT NULL THEN xxhash64(p.patient_id, p.effective_from) END AS patient_sk,
               e.patient_id, e.provider_id, e.facility_id, e.encounter_type, e.status, e.discharge_disposition,
               e.admit_ts, e.discharge_ts,
               CAST(date_format(e.admit_ts, 'yyyyMMdd') AS INT) AS admit_date_key,
               CAST(date_format(e.discharge_ts, 'yyyyMMdd') AS INT) AS discharge_date_key,
               CASE WHEN e.discharge_ts IS NOT NULL THEN datediff(e.discharge_ts, e.admit_ts) END AS length_of_stay_days,
               coalesce(dx.diagnosis_count, 0) AS diagnosis_count, dx.primary_icd10_code,
               coalesce(px.procedure_count, 0) AS procedure_count,
               CAST(coalesce(cl.total_billed_amount, 0) AS DECIMAL(14,2)) AS total_billed_amount,
               CAST(coalesce(cl.total_paid_amount, 0) AS DECIMAL(14,2)) AS total_paid_amount
        FROM {cur_encounters} e
        LEFT JOIN {silver}.patients p
               ON p.patient_id = e.patient_id
              AND e.admit_ts >= p.effective_from
              AND (p.effective_to IS NULL OR e.admit_ts < p.effective_to)
        LEFT JOIN dx ON dx.encounter_id = e.encounter_id
        LEFT JOIN px ON px.encounter_id = e.encounter_id
        LEFT JOIN cl ON cl.encounter_id = e.encounter_id
    """,
    "fact_claim": """
        SELECT claim_id, encounter_id, patient_id, payer_id, claim_status,
               billed_amount, allowed_amount, paid_amount, submitted_date, paid_date,
               CAST(date_format(submitted_date, 'yyyyMMdd') AS INT) AS submitted_date_key,
               CAST(date_format(paid_date, 'yyyyMMdd') AS INT) AS paid_date_key,
               datediff(paid_date, submitted_date) AS days_to_payment,
               claim_status = 'DENIED' AS is_denied, denial_reason
        FROM {cur_claims} claims
    """,
    "fact_lab_result": """
        SELECT lab_result_id, encounter_id, patient_id, loinc_code, test_name, result_value, unit,
               ref_low, ref_high,
               CASE WHEN result_value < ref_low THEN 'L' WHEN result_value > ref_high THEN 'H' ELSE 'N' END AS abnormal_flag,
               result_ts, CAST(date_format(result_ts, 'yyyyMMdd') AS INT) AS result_date_key
        FROM {cur_lab_results} lab_results
    """,
    "fact_prescription": """
        SELECT prescription_id, encounter_id, patient_id, ndc_code, drug_name, dose, frequency,
               start_date, end_date, datediff(end_date, start_date) + 1 AS days_supply
        FROM {cur_prescriptions} prescriptions
    """,
    # Aggregates: always fully recomputed (they are small) whenever their trigger table changes.
    # Unknown facility / payer is reported as -1 because these columns are part of the primary key.
    "agg_daily_census": """
        SELECT d.full_date AS census_date, coalesce(e.facility_id, -1) AS facility_id,
               count_if(CAST(e.admit_ts AS DATE) = d.full_date) AS admissions,
               count_if(CAST(e.discharge_ts AS DATE) = d.full_date) AS discharges,
               count_if(e.encounter_type = 'INPATIENT'
                        AND (e.discharge_ts IS NULL OR CAST(e.discharge_ts AS DATE) > d.full_date)) AS inpatient_census
        FROM {gold}.dim_date d
        JOIN {cur_encounters} e
          ON d.full_date >= CAST(e.admit_ts AS DATE)
         AND d.full_date <= coalesce(CAST(e.discharge_ts AS DATE), current_date())
        WHERE e.status <> 'CANCELLED' AND d.full_date <= current_date()
        GROUP BY 1, 2
    """,
    # 30-day readmission: an inpatient discharge followed by another inpatient admit within 30 days.
    "agg_readmissions_monthly": """
        WITH ip AS (
            SELECT patient_id, facility_id, admit_ts, discharge_ts,
                   lead(admit_ts) OVER (PARTITION BY patient_id ORDER BY admit_ts) AS next_admit_ts
            FROM {cur_encounters} encounters
            WHERE encounter_type = 'INPATIENT' AND status <> 'CANCELLED')
        SELECT CAST(date_trunc('MONTH', discharge_ts) AS DATE) AS discharge_month,
               coalesce(facility_id, -1) AS facility_id,
               count(*) AS index_discharges,
               count_if(next_admit_ts <= discharge_ts + INTERVAL 30 DAYS) AS readmissions_30d,
               round(count_if(next_admit_ts <= discharge_ts + INTERVAL 30 DAYS) / count(*), 4) AS readmission_rate
        FROM ip WHERE discharge_ts IS NOT NULL
        GROUP BY 1, 2
    """,
    "agg_payer_claims_monthly": """
        SELECT coalesce(payer_id, -1) AS payer_id, CAST(date_trunc('MONTH', submitted_date) AS DATE) AS claim_month,
               count(*) AS claim_count,
               CAST(sum(billed_amount) AS DECIMAL(16,2)) AS total_billed_amount,
               CAST(sum(allowed_amount) AS DECIMAL(16,2)) AS total_allowed_amount,
               CAST(sum(paid_amount) AS DECIMAL(16,2)) AS total_paid_amount,
               count_if(claim_status = 'DENIED') AS denied_count,
               round(count_if(claim_status = 'DENIED') / count(*), 4) AS denial_rate,
               round(avg(datediff(paid_date, submitted_date)), 1) AS avg_days_to_payment
        FROM {cur_claims} claims
        GROUP BY 1, 2
    """,
}


def current_rows_sql(t):
    """Silver source for Gold: SCD2 tables keep every version, Gold models read the current one.
    A key whose source row was deleted has no current version, so it disappears from Gold."""
    if SOURCE_TABLES[t]["scd"] == 2:
        return f"(SELECT * FROM {silver_table(t)} WHERE is_current)"
    return silver_table(t)


def build_gold_df(t):
    # {silver}.<table>  -> full Silver table (used for patients: Gold needs every version)
    # {cur_<table>}     -> current rows only (identical to the table for SCD1)
    refs = {f"cur_{s}": current_rows_sql(s) for s in SOURCE_TABLES}
    return spark.sql(GOLD_SQL[t].format(silver=SILVER, gold=GOLD, **refs))


def gold_schema(t):
    """Schema of the Gold Delta table = model output + bookkeeping columns."""
    model = build_gold_df(t).schema
    extra = spark.createDataFrame([], "_row_hash STRING, _gold_updated_at TIMESTAMP").schema
    return T.StructType(model.fields + extra.fields)
