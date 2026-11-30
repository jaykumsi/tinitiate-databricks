/* =====================================================================
   Healthcare source system (OLTP) - SQL Server
   ---------------------------------------------------------------------
   Creates database objects in schema [hc]. Every table carries a
   modified_at column (UTC). Applications (and the simulator proc)
   MUST set modified_at = SYSUTCDATETIME() on every INSERT/UPDATE:
   the batch pipeline uses it as an incremental watermark, and both
   batch and streaming pipelines use it to order changes.
   ===================================================================== */

IF DB_ID('HealthcareOLTP') IS NULL
    CREATE DATABASE HealthcareOLTP;
GO
USE HealthcareOLTP;
GO
IF SCHEMA_ID('hc') IS NULL EXEC('CREATE SCHEMA hc');
GO

-- ---------- Reference / master data ----------
CREATE TABLE hc.payers (
    payer_id      INT            NOT NULL PRIMARY KEY,
    payer_name    NVARCHAR(100)  NOT NULL,
    payer_type    NVARCHAR(30)   NOT NULL,          -- COMMERCIAL | MEDICARE | MEDICAID | SELF_PAY
    modified_at   DATETIME2(6)   NOT NULL DEFAULT SYSUTCDATETIME()
);

CREATE TABLE hc.facilities (
    facility_id   INT            NOT NULL PRIMARY KEY,
    facility_name NVARCHAR(100)  NOT NULL,
    facility_type NVARCHAR(30)   NOT NULL,          -- HOSPITAL | CLINIC | URGENT_CARE
    city          NVARCHAR(60)   NULL,
    state         CHAR(2)        NULL,
    bed_count     INT            NULL,
    modified_at   DATETIME2(6)   NOT NULL DEFAULT SYSUTCDATETIME()
);

CREATE TABLE hc.providers (
    provider_id   INT            NOT NULL PRIMARY KEY,
    npi           VARCHAR(10)    NOT NULL,
    first_name    NVARCHAR(60)   NOT NULL,
    last_name     NVARCHAR(60)   NOT NULL,
    specialty     NVARCHAR(60)   NULL,
    facility_id   INT            NULL REFERENCES hc.facilities(facility_id),
    is_active     BIT            NOT NULL DEFAULT 1,
    modified_at   DATETIME2(6)   NOT NULL DEFAULT SYSUTCDATETIME()
);

CREATE TABLE hc.patients (
    patient_id    INT            NOT NULL PRIMARY KEY,
    mrn           VARCHAR(20)    NOT NULL UNIQUE,   -- medical record number
    first_name    NVARCHAR(60)   NOT NULL,
    last_name     NVARCHAR(60)   NOT NULL,
    date_of_birth DATE           NOT NULL,
    gender        VARCHAR(10)    NULL,              -- raw values vary on purpose (M/Male/F/...)
    address_line  NVARCHAR(120)  NULL,
    city          NVARCHAR(60)   NULL,
    state         VARCHAR(2)     NULL,
    zip_code      VARCHAR(10)    NULL,
    phone         VARCHAR(20)    NULL,
    email         NVARCHAR(120)  NULL,
    payer_id      INT            NULL REFERENCES hc.payers(payer_id),
    member_id     VARCHAR(30)    NULL,
    modified_at   DATETIME2(6)   NOT NULL DEFAULT SYSUTCDATETIME()
);

-- ---------- Clinical / transactional data ----------
CREATE TABLE hc.encounters (
    encounter_id          INT           NOT NULL PRIMARY KEY,
    patient_id            INT           NOT NULL REFERENCES hc.patients(patient_id),
    provider_id           INT           NULL REFERENCES hc.providers(provider_id),
    facility_id           INT           NULL REFERENCES hc.facilities(facility_id),
    encounter_type        VARCHAR(20)   NOT NULL,   -- INPATIENT | OUTPATIENT | EMERGENCY | TELEHEALTH
    admit_ts              DATETIME2(6)  NOT NULL,
    discharge_ts          DATETIME2(6)  NULL,
    discharge_disposition VARCHAR(30)   NULL,       -- HOME | SNF | TRANSFER | EXPIRED | AMA
    status                VARCHAR(20)   NOT NULL,   -- OPEN | DISCHARGED | CANCELLED
    modified_at           DATETIME2(6)  NOT NULL DEFAULT SYSUTCDATETIME()
);
CREATE INDEX ix_encounters_patient ON hc.encounters(patient_id);

CREATE TABLE hc.diagnoses (
    diagnosis_id  INT            NOT NULL PRIMARY KEY,
    encounter_id  INT            NOT NULL REFERENCES hc.encounters(encounter_id),
    icd10_code    VARCHAR(10)    NOT NULL,
    description   NVARCHAR(200)  NULL,
    is_primary    BIT            NOT NULL DEFAULT 0,
    modified_at   DATETIME2(6)   NOT NULL DEFAULT SYSUTCDATETIME()
);

CREATE TABLE hc.procedures (
    procedure_id  INT            NOT NULL PRIMARY KEY,
    encounter_id  INT            NOT NULL REFERENCES hc.encounters(encounter_id),
    cpt_code      VARCHAR(10)    NOT NULL,
    description   NVARCHAR(200)  NULL,
    performed_ts  DATETIME2(6)   NULL,
    modified_at   DATETIME2(6)   NOT NULL DEFAULT SYSUTCDATETIME()
);

CREATE TABLE hc.prescriptions (
    prescription_id INT            NOT NULL PRIMARY KEY,
    encounter_id    INT            NULL REFERENCES hc.encounters(encounter_id),
    patient_id      INT            NOT NULL REFERENCES hc.patients(patient_id),
    ndc_code        VARCHAR(20)    NULL,
    drug_name       NVARCHAR(120)  NOT NULL,
    dose            NVARCHAR(40)   NULL,
    frequency       NVARCHAR(40)   NULL,
    start_date      DATE           NULL,
    end_date        DATE           NULL,
    modified_at     DATETIME2(6)   NOT NULL DEFAULT SYSUTCDATETIME()
);

CREATE TABLE hc.lab_results (
    lab_result_id INT            NOT NULL PRIMARY KEY,
    encounter_id  INT            NULL REFERENCES hc.encounters(encounter_id),
    patient_id    INT            NOT NULL REFERENCES hc.patients(patient_id),
    loinc_code    VARCHAR(20)    NOT NULL,
    test_name     NVARCHAR(120)  NOT NULL,
    result_value  DECIMAL(10,2)  NULL,
    unit          NVARCHAR(20)   NULL,
    ref_low       DECIMAL(10,2)  NULL,
    ref_high      DECIMAL(10,2)  NULL,
    result_ts     DATETIME2(6)   NOT NULL,
    modified_at   DATETIME2(6)   NOT NULL DEFAULT SYSUTCDATETIME()
);

-- ---------- Financial data ----------
CREATE TABLE hc.claims (
    claim_id        INT            NOT NULL PRIMARY KEY,
    encounter_id    INT            NOT NULL REFERENCES hc.encounters(encounter_id),
    patient_id      INT            NOT NULL REFERENCES hc.patients(patient_id),
    payer_id        INT            NULL REFERENCES hc.payers(payer_id),
    claim_status    VARCHAR(20)    NOT NULL,         -- SUBMITTED | PAID | DENIED | PENDING
    billed_amount   DECIMAL(12,2)  NOT NULL,
    allowed_amount  DECIMAL(12,2)  NULL,
    paid_amount     DECIMAL(12,2)  NULL,
    submitted_date  DATE           NOT NULL,
    paid_date       DATE           NULL,
    denial_reason   NVARCHAR(100)  NULL,
    modified_at     DATETIME2(6)   NOT NULL DEFAULT SYSUTCDATETIME()
);
GO
