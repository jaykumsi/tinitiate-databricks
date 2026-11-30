/* =====================================================================
   Activity simulator - generates realistic INSERT / UPDATE / DELETE
   traffic so you can watch changes flow Bronze -> Silver -> Gold ->
   Lakebase (both the batch watermark job and the CDC stream).

   Usage:
       EXEC hc.usp_simulate_activity;                 -- one round
       EXEC hc.usp_simulate_activity @new_encounters = 20;
   Loop it (e.g. from a SQL Agent job every minute) for a live demo.
   ===================================================================== */
USE HealthcareOLTP;
GO
CREATE OR ALTER PROCEDURE hc.usp_simulate_activity
    @new_encounters INT = 5
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @now DATETIME2(6) = SYSUTCDATETIME();
    DECLARE @base_enc INT = (SELECT ISNULL(MAX(encounter_id), 0) FROM hc.encounters);

    BEGIN TRAN;

    -- 1) New patient (INSERT)
    DECLARE @pid INT = (SELECT ISNULL(MAX(patient_id), 0) + 1 FROM hc.patients);
    INSERT INTO hc.patients (patient_id, mrn, first_name, last_name, date_of_birth, gender, address_line, city, state, zip_code, phone, email, payer_id, member_id, modified_at)
    VALUES (@pid, CONCAT('MRN', RIGHT('000000' + CAST(@pid AS VARCHAR(6)), 6)), 'new', 'PATIENT',
            DATEADD(DAY, -(ABS(CHECKSUM(NEWID())) % 25000) - 365, CAST(@now AS DATE)),
            'F', '1 New Rd', 'Dallas', 'TX', '75001', '214.555.0000', CONCAT('new', @pid, '@example.com'),
            1 + ABS(CHECKSUM(NEWID())) % 4, CONCAT('MBR', @pid * 7), @now);

    -- 2) New encounters with diagnoses, labs and claims (INSERT)
    ;WITH n AS (SELECT TOP (@new_encounters) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS i FROM sys.all_objects)
    INSERT INTO hc.encounters (encounter_id, patient_id, provider_id, facility_id, encounter_type, admit_ts, discharge_ts, discharge_disposition, status, modified_at)
    SELECT @base_enc + i,
           1 + ABS(CHECKSUM(NEWID())) % @pid,
           1 + i % 12,
           CASE WHEN i % 3 = 0 THEN 2 ELSE 1 END,
           CHOOSE(i % 4 + 1, 'INPATIENT', 'OUTPATIENT', 'EMERGENCY', 'TELEHEALTH'),
           DATEADD(MINUTE, -i, @now), NULL, NULL, 'OPEN', @now
    FROM n;

    INSERT INTO hc.diagnoses (diagnosis_id, encounter_id, icd10_code, description, is_primary, modified_at)
    SELECT encounter_id, encounter_id, 'J18.9', 'Pneumonia', 1, @now
    FROM hc.encounters WHERE encounter_id > @base_enc;

    INSERT INTO hc.lab_results (lab_result_id, encounter_id, patient_id, loinc_code, test_name, result_value, unit, ref_low, ref_high, result_ts, modified_at)
    SELECT encounter_id, encounter_id, patient_id, '2345-7', 'Glucose', 60 + ABS(CHECKSUM(NEWID())) % 200, 'mg/dL', 70, 99, @now, @now
    FROM hc.encounters WHERE encounter_id > @base_enc;

    -- 3) Discharge up to 3 previously opened encounters (UPDATE) and bill them (INSERT claim)
    UPDATE TOP (3) hc.encounters
       SET status = 'DISCHARGED', discharge_ts = @now, discharge_disposition = 'HOME', modified_at = @now
     WHERE status = 'OPEN' AND encounter_id <= @base_enc;

    INSERT INTO hc.claims (claim_id, encounter_id, patient_id, payer_id, claim_status, billed_amount, allowed_amount, paid_amount, submitted_date, paid_date, denial_reason, modified_at)
    SELECT e.encounter_id, e.encounter_id, e.patient_id, p.payer_id, 'SUBMITTED', 1500.00, NULL, NULL, CAST(@now AS DATE), NULL, NULL, @now
    FROM hc.encounters e JOIN hc.patients p ON p.patient_id = e.patient_id
    WHERE e.status = 'DISCHARGED' AND e.modified_at = @now
      AND NOT EXISTS (SELECT 1 FROM hc.claims c WHERE c.claim_id = e.encounter_id);

    -- 4) Adjudicate some submitted claims (UPDATE)
    UPDATE TOP (5) hc.claims
       SET claim_status   = CASE WHEN ABS(CHECKSUM(NEWID())) % 5 = 0 THEN 'DENIED' ELSE 'PAID' END,
           allowed_amount = billed_amount * 0.6,
           modified_at    = @now
     WHERE claim_status = 'SUBMITTED';
    UPDATE hc.claims
       SET paid_amount   = CASE WHEN claim_status = 'PAID' THEN allowed_amount * 0.9 END,
           paid_date     = CASE WHEN claim_status = 'PAID' THEN CAST(@now AS DATE) END,
           denial_reason = CASE WHEN claim_status = 'DENIED' THEN 'Not medically necessary' END
     WHERE modified_at = @now AND claim_status IN ('PAID', 'DENIED');

    -- 5) Patient moves house (UPDATE -> creates a new SCD Type 2 version in Silver/Gold)
    UPDATE TOP (1) hc.patients
       SET address_line = CONCAT(ABS(CHECKSUM(NEWID())) % 999, ' Elm St'),
           city = 'Frisco', zip_code = '75034', modified_at = @now
     WHERE patient_id = 1 + ABS(CHECKSUM(NEWID())) % @pid;

    -- 6) A diagnosis entered in error is removed (DELETE - only CDC sees this)
    DELETE TOP (1) FROM hc.diagnoses WHERE is_primary = 0;

    COMMIT;
    PRINT CONCAT('Simulated activity at ', CONVERT(VARCHAR(30), @now, 126));
END
GO
