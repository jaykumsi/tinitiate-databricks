# Databricks notebook source
# MAGIC %md
# MAGIC # 00 (demo) - Delta stand-in for the SQL Server source
# MAGIC
# MAGIC Use this when there is no SQL Server to connect to. It builds `<catalog>.demo_source.*`, Delta
# MAGIC tables with the **same columns as the SQL Server `hc` schema** and Change Data Feed on, so:
# MAGIC
# MAGIC * the batch job (`01_bronze_batch_jdbc`, `source_system = demo`) extracts them by `modified_at` watermark
# MAGIC * the streaming job (`01_bronze_stream_cdc`, `cdc_source = demo_cdf`) reads their change feed as CDC
# MAGIC
# MAGIC Silver and Gold do not know the difference.
# MAGIC
# MAGIC | `action` | What it does |
# MAGIC |---|---|
# MAGIC | `seed` | Creates the tables and loads the synthetic data of `sql/sqlserver/02_seed_data.sql` (only if empty) |
# MAGIC | `simulate` | Applies `rounds` rounds of activity like `hc.usp_simulate_activity`: new patient, new encounters with diagnoses and labs, discharges, new and adjudicated claims, an address change (SCD2) and a deleted diagnosis |
# MAGIC
# MAGIC Synthetic data only, no real PHI. Values are deliberately messy so Silver has something to cleanse.

# COMMAND ----------

# MAGIC %run ./common/config

# COMMAND ----------

# MAGIC %run ./common/medallion_lib

# COMMAND ----------

import random
import time

dbutils.widgets.dropdown("action", "seed", ["seed", "simulate"], "Action")
dbutils.widgets.text("rounds", "1", "Simulation rounds")
dbutils.widgets.text("round_pause_seconds", "0", "Pause between rounds")
dbutils.widgets.text("new_encounters", "5", "New encounters per round")

ACTION = dbutils.widgets.get("action")
ROUNDS = int(dbutils.widgets.get("rounds"))
PAUSE = int(dbutils.widgets.get("round_pause_seconds"))
NEW_ENCOUNTERS = int(dbutils.widgets.get("new_encounters"))

if SOURCE_SYSTEM != "demo":
    dbutils.notebook.exit(f"source_system = {SOURCE_SYSTEM}: demo source not used, nothing to do")


def ds(t):
    return f"{DEMO_SOURCE}.{t}"


def load(t, query):
    conform_to_source(t, spark.sql(query)).write.format("delta").mode("append").saveAsTable(ds(t))


def scalar(query):
    return spark.sql(query).first()[0]

# COMMAND ----------

# MAGIC %md ## Seed

# COMMAND ----------

def seed():
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {DEMO_SOURCE} COMMENT 'Delta stand-in for the SQL Server hc schema'")
    for t in SOURCE_TABLES:
        ensure_table(ds(t), source_schema(t), cdf=True)
    if scalar(f"SELECT count(*) FROM {ds('patients')}") > 0:
        print("demo_source already seeded - skipping")
        return

    load("payers", """
        SELECT * FROM VALUES (1,'BlueRiver Health Plan','COMMERCIAL'), (2,'Medicare Part A/B','MEDICARE'),
                             (3,'State Medicaid','MEDICAID'), (4,'Self Pay','SELF_PAY')
                   AS v(payer_id, payer_name, payer_type)
        CROSS JOIN (SELECT current_timestamp() AS modified_at)""")

    load("facilities", """
        SELECT * FROM VALUES (1,'Lakeside General Hospital','HOSPITAL','Dallas','TX',320),
                             (2,'Northside Family Clinic','CLINIC','Plano','TX',NULL),
                             (3,'Westend Urgent Care','URGENT_CARE','Irving','TX',12)
                   AS v(facility_id, facility_name, facility_type, city, state, bed_count)
        CROSS JOIN (SELECT current_timestamp() AS modified_at)""")

    load("providers", """
        SELECT v.*, true AS is_active, current_timestamp() AS modified_at FROM VALUES
          (1,'1234567890','Ana','Lopez','Internal Medicine',1), (2,'1234567891','Raj','Patel','Cardiology',1),
          (3,'1234567892','Mei','Chen','Emergency Medicine',1), (4,'1234567893','John','Smith','Orthopedics',1),
          (5,'1234567894','Sara','Khan','Pulmonology',1),       (6,'1234567895','Omar','Ali','Nephrology',1),
          (7,'1234567896','Lisa','Brown','Family Medicine',2),  (8,'1234567897','Tom','Wright','Pediatrics',2),
          (9,'1234567898','Nina','Rossi','Endocrinology',2),    (10,'1234567899','Ken','Sato','Family Medicine',3),
          (11,'1234567800','Ivy','Green','Emergency Medicine',3),(12,'1234567801','Sam','Reed','Dermatology',2),
          (99,'12345','bad','npi','Unknown',1)            -- invalid NPI -> quarantined in Silver
        AS v(provider_id, npi, first_name, last_name, specialty, facility_id)""")

    load("patients", """
        SELECT id AS patient_id,
               concat('MRN', lpad(CAST(id AS STRING), 6, '0')) AS mrn,
               element_at(array('james','MARY','Robert','patricia','Michael','Linda','david','Barbara','William','elizabeth'),
                          CAST(id % 10 + 1 AS INT)) AS first_name,
               element_at(array('Johnson','WILLIAMS','garcia','Miller','Davis','Martinez','Wilson','Anderson'),
                          CAST(id % 8 + 1 AS INT)) AS last_name,
               date_sub(current_date(), abs(hash(id, 'dob')) % 30000 + 365) AS date_of_birth,
               element_at(array('M','F','Male','female','m', CAST(NULL AS STRING)), CAST(id % 6 + 1 AS INT)) AS gender,
               concat(100 + id, ' Main St') AS address_line,
               element_at(array('Dallas','Plano','Irving','Frisco'), CAST(id % 4 + 1 AS INT)) AS city,
               element_at(array('tx','TX','Tx'), CAST(id % 3 + 1 AS INT)) AS state,
               CASE WHEN id % 5 = 0 THEN concat('75', lpad(CAST(id % 1000 AS STRING), 3, '0'), '-1234')
                    ELSE concat('75', lpad(CAST(id % 1000 AS STRING), 3, '0')) END AS zip_code,
               concat('(214) 555-', lpad(CAST(id AS STRING), 4, '0')) AS phone,
               concat('Patient', id, '@Example.com') AS email,
               id % 4 + 1 AS payer_id,
               concat('MBR', id * 7) AS member_id,
               current_timestamp() AS modified_at
        FROM range(1, 201)""")

    load("encounters", f"""
        WITH x AS (
          SELECT id AS encounter_id, id % 200 + 1 AS patient_id, id % 12 + 1 AS provider_id,
                 element_at(array('INPATIENT','OUTPATIENT','OUTPATIENT','EMERGENCY','TELEHEALTH'),
                            CAST(id % 5 + 1 AS INT)) AS encounter_type,
                 timestampadd(MINUTE, -abs(hash(id, 'admit')) % (730 * 1440), current_timestamp()) AS admit_ts
          FROM range(1, 601))
        SELECT x.encounter_id, x.patient_id, x.provider_id, p.facility_id, x.encounter_type, x.admit_ts,
               CASE WHEN x.encounter_type = 'INPATIENT' THEN timestampadd(HOUR, 24 * (1 + x.encounter_id % 7), x.admit_ts)
                    ELSE timestampadd(HOUR, 2, x.admit_ts) END AS discharge_ts,
               CASE WHEN x.encounter_type = 'INPATIENT'
                    THEN element_at(array('HOME','HOME','SNF','TRANSFER'), CAST(x.encounter_id % 4 + 1 AS INT))
                    ELSE 'HOME' END AS discharge_disposition,
               'DISCHARGED' AS status, current_timestamp() AS modified_at
        FROM x JOIN {ds('providers')} p ON p.provider_id = x.provider_id""")

    enc = ds("encounters")
    load("diagnoses", f"""
        SELECT encounter_id AS diagnosis_id, encounter_id,
               element_at(array('I10','E11.9','J18.9','I50.9','N18.3','M54.5','J44.1','R07.9'),
                          CAST(encounter_id % 8 + 1 AS INT)) AS icd10_code,
               element_at(array('Essential hypertension','Type 2 diabetes','Pneumonia','Heart failure',
                                'Chronic kidney disease stage 3','Low back pain','COPD with exacerbation','Chest pain'),
                          CAST(encounter_id % 8 + 1 AS INT)) AS description,
               true AS is_primary, current_timestamp() AS modified_at
        FROM {enc}
        UNION ALL
        SELECT 10000 + encounter_id, encounter_id, 'e78.5', 'Hyperlipidemia', false, current_timestamp()
        FROM {enc} WHERE encounter_id % 2 = 0""")

    load("procedures", f"""
        SELECT encounter_id AS procedure_id, encounter_id,
               element_at(array('99213','99223','93000','71046','80053'), CAST(encounter_id % 5 + 1 AS INT)) AS cpt_code,
               element_at(array('Office visit est. patient','Initial hospital care','ECG','Chest X-ray','Metabolic panel'),
                          CAST(encounter_id % 5 + 1 AS INT)) AS description,
               timestampadd(HOUR, 1, admit_ts) AS performed_ts, current_timestamp() AS modified_at
        FROM {enc}""")

    load("prescriptions", f"""
        SELECT encounter_id AS prescription_id, encounter_id, patient_id,
               element_at(array('00093-7214','00378-0221','00071-0155','59762-3304'), CAST(encounter_id % 4 + 1 AS INT)) AS ndc_code,
               element_at(array('Lisinopril','Metformin','Atorvastatin','Albuterol inhaler'), CAST(encounter_id % 4 + 1 AS INT)) AS drug_name,
               element_at(array('10 mg','500 mg','20 mg','90 mcg'), CAST(encounter_id % 4 + 1 AS INT)) AS dose,
               element_at(array('Once daily','Twice daily','Once daily','As needed'), CAST(encounter_id % 4 + 1 AS INT)) AS frequency,
               CAST(admit_ts AS DATE) AS start_date, date_add(CAST(admit_ts AS DATE), 30) AS end_date,
               current_timestamp() AS modified_at
        FROM {enc} WHERE encounter_id % 3 <> 0""")

    load("lab_results", f"""
        SELECT encounter_id AS lab_result_id, encounter_id, patient_id, '2345-7' AS loinc_code, 'Glucose' AS test_name,
               70 + abs(hash(encounter_id, 'glucose')) % 150 AS result_value, 'mg/dL' AS unit, 70 AS ref_low, 99 AS ref_high,
               timestampadd(HOUR, 2, admit_ts) AS result_ts, current_timestamp() AS modified_at
        FROM {enc}
        UNION ALL
        SELECT 10000 + encounter_id, encounter_id, patient_id, '2160-0', 'Creatinine',
               (50 + abs(hash(encounter_id, 'creatinine')) % 200) / 100.0, 'mg/dL', 0.6, 1.3,
               timestampadd(HOUR, 2, admit_ts), current_timestamp()
        FROM {enc}
        UNION ALL   -- missing value -> quarantined in Silver
        SELECT 99999, 1, 2, '2345-7', 'Glucose', NULL, 'mg/dL', 70, 99, current_timestamp(), current_timestamp()""")

    load("claims", f"""
        WITH b AS (
          SELECT e.*, p.payer_id,
                 CAST(CASE e.encounter_type WHEN 'INPATIENT' THEN 8000 WHEN 'EMERGENCY' THEN 2500 ELSE 250 END
                      + (e.encounter_id % 50) * 37 AS DECIMAL(12,2)) AS billed,
                 e.encounter_id % 10 = 0 AS denied, e.encounter_id % 7 = 0 AS pending
          FROM {enc} e JOIN {ds('patients')} p ON p.patient_id = e.patient_id)
        SELECT encounter_id AS claim_id, encounter_id, patient_id, payer_id,
               CASE WHEN denied THEN 'DENIED' WHEN pending THEN 'SUBMITTED' ELSE 'PAID' END AS claim_status,
               billed AS billed_amount, billed * 0.6 AS allowed_amount,
               CASE WHEN denied OR pending THEN NULL ELSE billed * 0.55 END AS paid_amount,
               CAST(timestampadd(DAY, 2, discharge_ts) AS DATE) AS submitted_date,
               CASE WHEN denied OR pending THEN NULL
                    ELSE CAST(timestampadd(DAY, 20 + encounter_id % 25, discharge_ts) AS DATE) END AS paid_date,
               CASE WHEN denied THEN 'Missing prior authorization' END AS denial_reason,
               current_timestamp() AS modified_at
        FROM b""")
    print("demo_source seeded")

# COMMAND ----------

# MAGIC %md ## Simulate activity (same steps as `hc.usp_simulate_activity`)

# COMMAND ----------

def ids(query):
    return [r[0] for r in spark.sql(query).collect()]


def in_list(values):
    return ", ".join(str(v) for v in values)


def simulate_round(n_new):
    base_enc = scalar(f"SELECT coalesce(max(encounter_id), 0) FROM {ds('encounters')}")
    pid = scalar(f"SELECT coalesce(max(patient_id), 0) + 1 FROM {ds('patients')}")

    # 1) new patient (INSERT)
    load("patients", f"""
        SELECT {pid} AS patient_id, concat('MRN', lpad('{pid}', 6, '0')) AS mrn, 'new' AS first_name,
               'PATIENT' AS last_name, date_sub(current_date(), {random.randint(365, 25000)}) AS date_of_birth,
               'F' AS gender, '1 New Rd' AS address_line, 'Dallas' AS city, 'TX' AS state, '75001' AS zip_code,
               '214.555.0000' AS phone, 'new{pid}@example.com' AS email, {random.randint(1, 4)} AS payer_id,
               'MBR{pid * 7}' AS member_id, current_timestamp() AS modified_at""")

    # 2) new open encounters, each with a diagnosis and a lab (INSERT)
    load("encounters", f"""
        SELECT {base_enc} + id AS encounter_id, 1 + CAST(rand() * {pid} AS INT) AS patient_id,
               1 + id % 12 AS provider_id, CASE WHEN id % 3 = 0 THEN 2 ELSE 1 END AS facility_id,
               element_at(array('INPATIENT','OUTPATIENT','EMERGENCY','TELEHEALTH'), CAST(id % 4 + 1 AS INT)) AS encounter_type,
               timestampadd(MINUTE, -CAST(id AS INT), current_timestamp()) AS admit_ts,
               CAST(NULL AS TIMESTAMP) AS discharge_ts, CAST(NULL AS STRING) AS discharge_disposition,
               'OPEN' AS status, current_timestamp() AS modified_at
        FROM range(1, {n_new + 1})""")
    load("diagnoses", f"""
        SELECT encounter_id AS diagnosis_id, encounter_id, 'J18.9' AS icd10_code, 'Pneumonia' AS description,
               true AS is_primary, current_timestamp() AS modified_at
        FROM {ds('encounters')} WHERE encounter_id > {base_enc}""")
    load("lab_results", f"""
        SELECT encounter_id AS lab_result_id, encounter_id, patient_id, '2345-7' AS loinc_code, 'Glucose' AS test_name,
               60 + CAST(rand() * 200 AS INT) AS result_value, 'mg/dL' AS unit, 70 AS ref_low, 99 AS ref_high,
               current_timestamp() AS result_ts, current_timestamp() AS modified_at
        FROM {ds('encounters')} WHERE encounter_id > {base_enc}""")

    # 3) discharge up to 3 earlier open encounters (UPDATE) and bill them (INSERT claim)
    to_discharge = ids(f"SELECT encounter_id FROM {ds('encounters')} "
                       f"WHERE status = 'OPEN' AND encounter_id <= {base_enc} ORDER BY encounter_id LIMIT 3")
    if to_discharge:
        spark.sql(f"""UPDATE {ds('encounters')}
                      SET status = 'DISCHARGED', discharge_ts = current_timestamp(),
                          discharge_disposition = 'HOME', modified_at = current_timestamp()
                      WHERE encounter_id IN ({in_list(to_discharge)})""")
        load("claims", f"""
            SELECT e.encounter_id AS claim_id, e.encounter_id, e.patient_id, p.payer_id, 'SUBMITTED' AS claim_status,
                   1500.00 AS billed_amount, CAST(NULL AS DECIMAL(12,2)) AS allowed_amount,
                   CAST(NULL AS DECIMAL(12,2)) AS paid_amount, current_date() AS submitted_date,
                   CAST(NULL AS DATE) AS paid_date, CAST(NULL AS STRING) AS denial_reason,
                   current_timestamp() AS modified_at
            FROM {ds('encounters')} e JOIN {ds('patients')} p ON p.patient_id = e.patient_id
            WHERE e.encounter_id IN ({in_list(to_discharge)})
              AND NOT EXISTS (SELECT 1 FROM {ds('claims')} c WHERE c.claim_id = e.encounter_id)""")

    # 4) adjudicate up to 5 submitted claims (UPDATE): about 1 in 5 denied
    submitted = ids(f"SELECT claim_id FROM {ds('claims')} WHERE claim_status = 'SUBMITTED' ORDER BY claim_id LIMIT 5")
    denied = [c for c in submitted if random.random() < 0.2]
    paid = [c for c in submitted if c not in denied]
    if paid:
        spark.sql(f"""UPDATE {ds('claims')}
                      SET claim_status = 'PAID', allowed_amount = billed_amount * 0.6,
                          paid_amount = billed_amount * 0.54, paid_date = current_date(), modified_at = current_timestamp()
                      WHERE claim_id IN ({in_list(paid)})""")
    if denied:
        spark.sql(f"""UPDATE {ds('claims')}
                      SET claim_status = 'DENIED', allowed_amount = billed_amount * 0.6,
                          denial_reason = 'Not medically necessary', modified_at = current_timestamp()
                      WHERE claim_id IN ({in_list(denied)})""")

    # 5) a patient moves house (UPDATE -> new SCD2 version in Silver)
    mover = random.randint(1, pid)
    spark.sql(f"""UPDATE {ds('patients')}
                  SET address_line = '{random.randint(1, 999)} Elm St', city = 'Frisco', zip_code = '75034',
                      modified_at = current_timestamp()
                  WHERE patient_id = {mover}""")

    # 6) a secondary diagnosis entered in error is removed (DELETE - only the CDC stream sees this)
    gone = ids(f"SELECT diagnosis_id FROM {ds('diagnoses')} WHERE NOT is_primary ORDER BY diagnosis_id LIMIT 1")
    if gone:
        spark.sql(f"DELETE FROM {ds('diagnoses')} WHERE diagnosis_id = {gone[0]}")

    print(f"round done: patient {pid} added, encounters {base_enc + 1}-{base_enc + n_new} opened, "
          f"discharged {to_discharge}, paid {paid}, denied {denied}, patient {mover} moved, deleted diagnosis {gone}")

# COMMAND ----------

if ACTION == "seed":
    seed()
else:
    for r in range(ROUNDS):
        simulate_round(NEW_ENCOUNTERS)
        if PAUSE and r < ROUNDS - 1:
            time.sleep(PAUSE)

# COMMAND ----------

display(spark.sql(f"""
    SELECT '{ds('patients')}' AS t, count(*) AS n FROM {ds('patients')} UNION ALL
    SELECT 'encounters', count(*) FROM {ds('encounters')} UNION ALL
    SELECT 'claims', count(*) FROM {ds('claims')} UNION ALL
    SELECT 'diagnoses', count(*) FROM {ds('diagnoses')}"""))
