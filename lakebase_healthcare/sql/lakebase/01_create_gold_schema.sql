-- =====================================================================
-- Lakebase (Databricks managed Postgres) - the GOLD LAYER
-- ---------------------------------------------------------------------
-- Gold is stored only here (no Delta copy). 03_gold runs this script
-- automatically when init_schema = yes; it is safe to re-run.
-- Column names/types mirror the Gold models in notebooks/common/gold_models.py.
-- _row_hash lets 03_gold skip rows whose content did not change.
--
-- Identities: the instance creator can run this as-is. To let a job's
-- service principal publish, create its Postgres role first, e.g.:
--   CREATE EXTENSION IF NOT EXISTS databricks_auth;
--   SELECT databricks_create_role('<service-principal-application-id>', 'SERVICE_PRINCIPAL');
--   GRANT CREATE, USAGE ON SCHEMA hc_gold, hc_gold_stage TO "<service-principal-application-id>";
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS hc_gold;
CREATE SCHEMA IF NOT EXISTS hc_gold_stage;   -- per-table staging used by the upsert

-- ---------- Dimensions ----------
CREATE TABLE IF NOT EXISTS hc_gold.dim_date (
    date_key          INTEGER PRIMARY KEY,
    full_date         DATE NOT NULL,
    year              INTEGER, quarter INTEGER, month INTEGER, month_name TEXT,
    day_of_month      INTEGER, day_of_week INTEGER, day_name TEXT, is_weekend BOOLEAN,
    _row_hash         TEXT,
    _gold_updated_at  TIMESTAMP
);

CREATE TABLE IF NOT EXISTS hc_gold.dim_payer (
    payer_id          INTEGER PRIMARY KEY,
    payer_name        TEXT, payer_type TEXT,
    _row_hash         TEXT,
    _gold_updated_at  TIMESTAMP
);

CREATE TABLE IF NOT EXISTS hc_gold.dim_facility (
    facility_id       INTEGER PRIMARY KEY,
    facility_name     TEXT, facility_type TEXT, city TEXT, state TEXT, bed_count INTEGER,
    _row_hash         TEXT,
    _gold_updated_at  TIMESTAMP
);

CREATE TABLE IF NOT EXISTS hc_gold.dim_provider (
    provider_id       INTEGER PRIMARY KEY,
    npi               TEXT, provider_name TEXT, specialty TEXT, facility_id INTEGER, is_active BOOLEAN,
    _row_hash         TEXT,
    _gold_updated_at  TIMESTAMP
);

CREATE TABLE IF NOT EXISTS hc_gold.dim_patient (          -- SCD Type 2
    patient_sk        BIGINT PRIMARY KEY,
    patient_id        INTEGER NOT NULL,
    mrn               TEXT, first_name TEXT, last_name TEXT, full_name TEXT,
    date_of_birth     DATE, gender TEXT, city TEXT, state TEXT, zip_code TEXT,
    payer_id          INTEGER, member_id TEXT,
    effective_from    TIMESTAMP, effective_to TIMESTAMP, is_current BOOLEAN,
    _row_hash         TEXT,
    _gold_updated_at  TIMESTAMP
);
CREATE INDEX IF NOT EXISTS ix_dim_patient_current ON hc_gold.dim_patient (patient_id) WHERE is_current;
CREATE INDEX IF NOT EXISTS ix_dim_patient_mrn     ON hc_gold.dim_patient (mrn);

-- ---------- Facts ----------
CREATE TABLE IF NOT EXISTS hc_gold.fact_encounter (
    encounter_id          INTEGER PRIMARY KEY,
    patient_sk            BIGINT, patient_id INTEGER, provider_id INTEGER, facility_id INTEGER,
    encounter_type        TEXT, status TEXT, discharge_disposition TEXT,
    admit_ts              TIMESTAMP, discharge_ts TIMESTAMP,
    admit_date_key        INTEGER, discharge_date_key INTEGER,
    length_of_stay_days   INTEGER,
    diagnosis_count       BIGINT, primary_icd10_code TEXT, procedure_count BIGINT,
    total_billed_amount   NUMERIC(14,2), total_paid_amount NUMERIC(14,2),
    _row_hash             TEXT,
    _gold_updated_at      TIMESTAMP
);
CREATE INDEX IF NOT EXISTS ix_fact_encounter_patient ON hc_gold.fact_encounter (patient_id, admit_ts DESC);
CREATE INDEX IF NOT EXISTS ix_fact_encounter_open    ON hc_gold.fact_encounter (facility_id) WHERE status = 'OPEN';

CREATE TABLE IF NOT EXISTS hc_gold.fact_claim (
    claim_id            INTEGER PRIMARY KEY,
    encounter_id        INTEGER, patient_id INTEGER, payer_id INTEGER, claim_status TEXT,
    billed_amount       NUMERIC(12,2), allowed_amount NUMERIC(12,2), paid_amount NUMERIC(12,2),
    submitted_date      DATE, paid_date DATE, submitted_date_key INTEGER, paid_date_key INTEGER,
    days_to_payment     INTEGER, is_denied BOOLEAN, denial_reason TEXT,
    _row_hash           TEXT,
    _gold_updated_at    TIMESTAMP
);
CREATE INDEX IF NOT EXISTS ix_fact_claim_patient ON hc_gold.fact_claim (patient_id);

CREATE TABLE IF NOT EXISTS hc_gold.fact_lab_result (
    lab_result_id     INTEGER PRIMARY KEY,
    encounter_id      INTEGER, patient_id INTEGER, loinc_code TEXT, test_name TEXT,
    result_value      NUMERIC(10,2), unit TEXT, ref_low NUMERIC(10,2), ref_high NUMERIC(10,2),
    abnormal_flag     TEXT, result_ts TIMESTAMP, result_date_key INTEGER,
    _row_hash         TEXT,
    _gold_updated_at  TIMESTAMP
);
CREATE INDEX IF NOT EXISTS ix_fact_lab_patient ON hc_gold.fact_lab_result (patient_id, result_ts DESC);

CREATE TABLE IF NOT EXISTS hc_gold.fact_prescription (
    prescription_id   INTEGER PRIMARY KEY,
    encounter_id      INTEGER, patient_id INTEGER, ndc_code TEXT, drug_name TEXT,
    dose              TEXT, frequency TEXT, start_date DATE, end_date DATE, days_supply INTEGER,
    _row_hash         TEXT,
    _gold_updated_at  TIMESTAMP
);
CREATE INDEX IF NOT EXISTS ix_fact_rx_patient ON hc_gold.fact_prescription (patient_id);

-- ---------- Aggregates ----------
CREATE TABLE IF NOT EXISTS hc_gold.agg_daily_census (
    census_date       DATE, facility_id INTEGER,
    admissions        BIGINT, discharges BIGINT, inpatient_census BIGINT,
    _row_hash         TEXT,
    _gold_updated_at  TIMESTAMP,
    PRIMARY KEY (census_date, facility_id)
);

CREATE TABLE IF NOT EXISTS hc_gold.agg_readmissions_monthly (
    discharge_month   DATE, facility_id INTEGER,
    index_discharges  BIGINT, readmissions_30d BIGINT, readmission_rate DOUBLE PRECISION,
    _row_hash         TEXT,
    _gold_updated_at  TIMESTAMP,
    PRIMARY KEY (discharge_month, facility_id)
);

CREATE TABLE IF NOT EXISTS hc_gold.agg_payer_claims_monthly (
    payer_id              INTEGER, claim_month DATE,
    claim_count           BIGINT,
    total_billed_amount   NUMERIC(16,2), total_allowed_amount NUMERIC(16,2), total_paid_amount NUMERIC(16,2),
    denied_count          BIGINT, denial_rate DOUBLE PRECISION, avg_days_to_payment DOUBLE PRECISION,
    _row_hash             TEXT,
    _gold_updated_at      TIMESTAMP,
    PRIMARY KEY (payer_id, claim_month)
);

-- ---------- Upgrade: tables created before Gold moved to Lakebase lack _row_hash ----------
ALTER TABLE hc_gold.dim_date ADD COLUMN IF NOT EXISTS _row_hash TEXT;
ALTER TABLE hc_gold.dim_payer ADD COLUMN IF NOT EXISTS _row_hash TEXT;
ALTER TABLE hc_gold.dim_facility ADD COLUMN IF NOT EXISTS _row_hash TEXT;
ALTER TABLE hc_gold.dim_provider ADD COLUMN IF NOT EXISTS _row_hash TEXT;
ALTER TABLE hc_gold.dim_patient ADD COLUMN IF NOT EXISTS _row_hash TEXT;
ALTER TABLE hc_gold.fact_encounter ADD COLUMN IF NOT EXISTS _row_hash TEXT;
ALTER TABLE hc_gold.fact_claim ADD COLUMN IF NOT EXISTS _row_hash TEXT;
ALTER TABLE hc_gold.fact_lab_result ADD COLUMN IF NOT EXISTS _row_hash TEXT;
ALTER TABLE hc_gold.fact_prescription ADD COLUMN IF NOT EXISTS _row_hash TEXT;
ALTER TABLE hc_gold.agg_daily_census ADD COLUMN IF NOT EXISTS _row_hash TEXT;
ALTER TABLE hc_gold.agg_readmissions_monthly ADD COLUMN IF NOT EXISTS _row_hash TEXT;
ALTER TABLE hc_gold.agg_payer_claims_monthly ADD COLUMN IF NOT EXISTS _row_hash TEXT;

-- ---------- App-facing views (low-latency lookups for care / billing apps) ----------
CREATE OR REPLACE VIEW hc_gold.vw_patient_current AS
SELECT patient_id, mrn, full_name, date_of_birth,
       date_part('year', age(date_of_birth))::INT AS age_years,
       gender, city, state, zip_code, payer_id, member_id
FROM hc_gold.dim_patient WHERE is_current;

CREATE OR REPLACE VIEW hc_gold.vw_patient_360 AS
SELECT p.patient_id, p.mrn, p.full_name, p.age_years, py.payer_name,
       count(DISTINCT e.encounter_id)                          AS encounters,
       max(e.admit_ts)                                         AS last_visit_ts,
       count(DISTINCT e.encounter_id) FILTER (WHERE e.status = 'OPEN') AS open_encounters,
       coalesce(sum(e.total_billed_amount), 0)                 AS lifetime_billed,
       coalesce(sum(e.total_paid_amount), 0)                   AS lifetime_paid
FROM hc_gold.vw_patient_current p
LEFT JOIN hc_gold.dim_payer py     ON py.payer_id = p.payer_id
LEFT JOIN hc_gold.fact_encounter e ON e.patient_id = p.patient_id
GROUP BY p.patient_id, p.mrn, p.full_name, p.age_years, py.payer_name;

CREATE OR REPLACE VIEW hc_gold.vw_open_inpatients AS
SELECT e.encounter_id, e.facility_id, f.facility_name, e.patient_id, p.full_name, e.admit_ts,
       (now()::date - e.admit_ts::date) AS days_in_house, e.primary_icd10_code
FROM hc_gold.fact_encounter e
JOIN hc_gold.dim_facility f ON f.facility_id = e.facility_id
LEFT JOIN hc_gold.vw_patient_current p ON p.patient_id = e.patient_id
WHERE e.encounter_type = 'INPATIENT' AND e.status = 'OPEN';
