/* =====================================================================
   Seed data for HealthcareOLTP (synthetic - no real PHI)
   Generates: 4 payers, 3 facilities, 12 providers, 200 patients,
   ~600 encounters plus diagnoses, procedures, prescriptions, labs, claims.
   Raw values are intentionally a little messy (gender, phone, zip,
   name casing) so the Silver layer has something to cleanse.
   ===================================================================== */
USE HealthcareOLTP;
GO
SET NOCOUNT ON;

INSERT INTO hc.payers (payer_id, payer_name, payer_type) VALUES
 (1, 'BlueRiver Health Plan', 'COMMERCIAL'),
 (2, 'Medicare Part A/B',     'MEDICARE'),
 (3, 'State Medicaid',        'MEDICAID'),
 (4, 'Self Pay',              'SELF_PAY');

INSERT INTO hc.facilities (facility_id, facility_name, facility_type, city, state, bed_count) VALUES
 (1, 'Lakeside General Hospital', 'HOSPITAL',    'Dallas',  'TX', 320),
 (2, 'Northside Family Clinic',   'CLINIC',      'Plano',   'TX', NULL),
 (3, 'Westend Urgent Care',       'URGENT_CARE', 'Irving',  'TX', 12);

INSERT INTO hc.providers (provider_id, npi, first_name, last_name, specialty, facility_id) VALUES
 (1,'1234567890','Ana','Lopez','Internal Medicine',1),  (2,'1234567891','Raj','Patel','Cardiology',1),
 (3,'1234567892','Mei','Chen','Emergency Medicine',1),  (4,'1234567893','John','Smith','Orthopedics',1),
 (5,'1234567894','Sara','Khan','Pulmonology',1),        (6,'1234567895','Omar','Ali','Nephrology',1),
 (7,'1234567896','Lisa','Brown','Family Medicine',2),   (8,'1234567897','Tom','Wright','Pediatrics',2),
 (9,'1234567898','Nina','Rossi','Endocrinology',2),     (10,'1234567899','Ken','Sato','Family Medicine',3),
 (11,'1234567800','Ivy','Green','Emergency Medicine',3),(12,'1234567801','Sam','Reed','Dermatology',2);

-- Numbers helper
DECLARE @n TABLE (n INT PRIMARY KEY);
INSERT INTO @n SELECT TOP (2000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) FROM sys.all_objects a CROSS JOIN sys.all_objects b;

-- Patients
INSERT INTO hc.patients (patient_id, mrn, first_name, last_name, date_of_birth, gender, address_line, city, state, zip_code, phone, email, payer_id, member_id)
SELECT n,
       CONCAT('MRN', RIGHT('000000' + CAST(n AS VARCHAR(6)), 6)),
       CHOOSE(n % 10 + 1, 'james','MARY','Robert','patricia','Michael','Linda','david','Barbara','William','elizabeth'),
       CHOOSE(n % 8 + 1, 'Johnson','WILLIAMS','garcia','Miller','Davis','Martinez','Wilson','Anderson'),
       DATEADD(DAY, -(ABS(CHECKSUM(NEWID())) % 30000) - 365, CAST(GETDATE() AS DATE)),
       CHOOSE(n % 6 + 1, 'M', 'F', 'Male', 'female', 'm', NULL),
       CONCAT(100 + n, ' Main St'),
       CHOOSE(n % 4 + 1, 'Dallas', 'Plano', 'Irving', 'Frisco'),
       CHOOSE(n % 3 + 1, 'tx', 'TX', 'Tx'),
       CASE WHEN n % 5 = 0 THEN CONCAT('75', RIGHT('000' + CAST(n AS VARCHAR(3)), 3), '-1234') ELSE CONCAT('75', RIGHT('000' + CAST(n AS VARCHAR(3)), 3)) END,
       CONCAT('(214) 555-', RIGHT('0000' + CAST(n AS VARCHAR(4)), 4)),
       CONCAT('Patient', n, '@Example.com'),
       n % 4 + 1,
       CONCAT('MBR', n * 7)
FROM @n WHERE n <= 200;

-- Encounters (3 per patient on average, last 2 years)
INSERT INTO hc.encounters (encounter_id, patient_id, provider_id, facility_id, encounter_type, admit_ts, discharge_ts, discharge_disposition, status)
SELECT x.n, x.patient_id, x.provider_id, p.facility_id, x.encounter_type, x.admit_ts,
       CASE WHEN x.encounter_type = 'INPATIENT' THEN DATEADD(HOUR, 24 * (1 + x.n % 7), x.admit_ts)
            ELSE DATEADD(HOUR, 2, x.admit_ts) END,
       CASE WHEN x.encounter_type = 'INPATIENT' THEN CHOOSE(x.n % 4 + 1, 'HOME', 'HOME', 'SNF', 'TRANSFER') ELSE 'HOME' END,
       'DISCHARGED'
FROM (
    SELECT n,
           (n % 200) + 1 AS patient_id,
           (n % 12) + 1  AS provider_id,
           CHOOSE(n % 5 + 1, 'INPATIENT', 'OUTPATIENT', 'OUTPATIENT', 'EMERGENCY', 'TELEHEALTH') AS encounter_type,
           DATEADD(MINUTE, -(ABS(CHECKSUM(NEWID())) % (730 * 1440)), SYSUTCDATETIME()) AS admit_ts
    FROM @n WHERE n <= 600
) x
JOIN hc.providers p ON p.provider_id = x.provider_id;

-- Diagnoses (1 primary + 1 secondary on every other encounter)
INSERT INTO hc.diagnoses (diagnosis_id, encounter_id, icd10_code, description, is_primary)
SELECT encounter_id, encounter_id,
       CHOOSE(encounter_id % 8 + 1, 'I10', 'E11.9', 'J18.9', 'I50.9', 'N18.3', 'M54.5', 'J44.1', 'R07.9'),
       CHOOSE(encounter_id % 8 + 1, 'Essential hypertension', 'Type 2 diabetes', 'Pneumonia', 'Heart failure',
              'Chronic kidney disease stage 3', 'Low back pain', 'COPD with exacerbation', 'Chest pain'),
       1
FROM hc.encounters;
INSERT INTO hc.diagnoses (diagnosis_id, encounter_id, icd10_code, description, is_primary)
SELECT 10000 + encounter_id, encounter_id, 'e78.5', 'Hyperlipidemia', 0   -- lower-case on purpose
FROM hc.encounters WHERE encounter_id % 2 = 0;

-- Procedures
INSERT INTO hc.procedures (procedure_id, encounter_id, cpt_code, description, performed_ts)
SELECT encounter_id, encounter_id,
       CHOOSE(encounter_id % 5 + 1, '99213', '99223', '93000', '71046', '80053'),
       CHOOSE(encounter_id % 5 + 1, 'Office visit est. patient', 'Initial hospital care', 'ECG', 'Chest X-ray', 'Metabolic panel'),
       DATEADD(HOUR, 1, admit_ts)
FROM hc.encounters;

-- Prescriptions
INSERT INTO hc.prescriptions (prescription_id, encounter_id, patient_id, ndc_code, drug_name, dose, frequency, start_date, end_date)
SELECT encounter_id, encounter_id, patient_id,
       CHOOSE(encounter_id % 4 + 1, '00093-7214', '00378-0221', '00071-0155', '59762-3304'),
       CHOOSE(encounter_id % 4 + 1, 'Lisinopril', 'Metformin', 'Atorvastatin', 'Albuterol inhaler'),
       CHOOSE(encounter_id % 4 + 1, '10 mg', '500 mg', '20 mg', '90 mcg'),
       CHOOSE(encounter_id % 4 + 1, 'Once daily', 'Twice daily', 'Once daily', 'As needed'),
       CAST(admit_ts AS DATE),
       DATEADD(DAY, 30, CAST(admit_ts AS DATE))
FROM hc.encounters WHERE encounter_id % 3 <> 0;

-- Lab results (2 per encounter)
INSERT INTO hc.lab_results (lab_result_id, encounter_id, patient_id, loinc_code, test_name, result_value, unit, ref_low, ref_high, result_ts)
SELECT encounter_id, encounter_id, patient_id, '2345-7', 'Glucose', 70 + ABS(CHECKSUM(NEWID())) % 150, 'mg/dL', 70, 99, DATEADD(HOUR, 2, admit_ts)
FROM hc.encounters
UNION ALL
SELECT 10000 + encounter_id, encounter_id, patient_id, '2160-0', 'Creatinine', (50 + ABS(CHECKSUM(NEWID())) % 200) / 100.0, 'mg/dL', 0.6, 1.3, DATEADD(HOUR, 2, admit_ts)
FROM hc.encounters;

-- Claims (1 per encounter)
INSERT INTO hc.claims (claim_id, encounter_id, patient_id, payer_id, claim_status, billed_amount, allowed_amount, paid_amount, submitted_date, paid_date, denial_reason)
SELECT e.encounter_id, e.encounter_id, e.patient_id, p.payer_id,
       CASE WHEN e.encounter_id % 10 = 0 THEN 'DENIED' WHEN e.encounter_id % 7 = 0 THEN 'SUBMITTED' ELSE 'PAID' END,
       b.billed, b.billed * 0.6,
       CASE WHEN e.encounter_id % 10 = 0 OR e.encounter_id % 7 = 0 THEN NULL ELSE b.billed * 0.55 END,
       CAST(DATEADD(DAY, 2, e.discharge_ts) AS DATE),
       CASE WHEN e.encounter_id % 10 = 0 OR e.encounter_id % 7 = 0 THEN NULL ELSE CAST(DATEADD(DAY, 20 + e.encounter_id % 25, e.discharge_ts) AS DATE) END,
       CASE WHEN e.encounter_id % 10 = 0 THEN 'Missing prior authorization' END
FROM hc.encounters e
JOIN hc.patients p ON p.patient_id = e.patient_id
CROSS APPLY (SELECT CAST(CASE e.encounter_type WHEN 'INPATIENT' THEN 8000 WHEN 'EMERGENCY' THEN 2500 ELSE 250 END
                         + (e.encounter_id % 50) * 37 AS DECIMAL(12,2)) AS billed) b;

-- A few deliberately bad rows for the Silver data-quality rules
INSERT INTO hc.lab_results (lab_result_id, encounter_id, patient_id, loinc_code, test_name, result_value, unit, ref_low, ref_high, result_ts)
VALUES (99999, 1, 2, '2345-7', 'Glucose', NULL, 'mg/dL', 70, 99, SYSUTCDATETIME());      -- missing value -> quarantined
INSERT INTO hc.providers (provider_id, npi, first_name, last_name, specialty, facility_id)
VALUES (99, '12345', 'bad', 'npi', 'Unknown', 1);                                       -- invalid NPI -> quarantined

PRINT 'Seed complete';
GO
