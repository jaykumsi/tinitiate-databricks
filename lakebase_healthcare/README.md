# Healthcare Lakebase: Medallion Lakehouse on Databricks

© TINITIATE.COM

This project builds a healthcare data platform on Databricks for **SQL Server, API and flat-file** source patterns. The reference pipelines implement SQL Server plus a demo-source fallback, move data into **Bronze → Silver** Delta tables in Unity Catalog, and build the **Gold** layer directly in **Databricks Lakebase** (managed Postgres), where apps and analysts read it. Gold is stored only in Lakebase, so there is no duplicate Delta copy. It has a **batch** path and a **streaming** path, and both share the same Silver and Gold code.

## CONTENTS

- [Architecture](#architecture)
- [Healthcare data model](#healthcare-data-model)
- [Medallion layers](#medallion-layers)
- [Batch vs streaming](#batch-vs-streaming)
- [Project layout](#project-layout)
- [Setup](#setup)
- [Run the pipelines](#run-the-pipelines)
- [Verify and demo](#verify-and-demo)
- [Design notes](#design-notes)
- [Production checklist](#production-checklist)
- [Troubleshooting](#troubleshooting)

---

## Architecture

![Healthcare data platform architecture](../images/healthcare_lakebase_architecture.svg)

```mermaid
flowchart LR
    subgraph SRC["Healthcare data sources"]
        SQL[("SQL Server<br/>HealthcareOLTP · hc.*")]
        CDC[("SQL Server CDC<br/>cdc.* change tables")]
        API["Healthcare / partner APIs<br/>FHIR · REST · JSON"]
        FILES["Flat files<br/>CSV · JSON · Parquet"]
        SQL -- "CDC capture" --> CDC
    end

    subgraph ING["Batch and change ingestion"]
        BATCH["JDBC watermark<br/>API pulls · file landing"]
        STREAM["CDC poll<br/>Debezium / Kafka"]
    end

    subgraph DBX["Databricks: Unity Catalog catalog healthcare (Delta)"]
        direction LR
        B[("bronze.*<br/>append-only raw changes")]
        S[("silver.*<br/>cleansed, SCD1 / SCD2")]
        Q[("ops.dq_quarantine")]
        B -- "02_silver<br/>foreachBatch MERGE" --> S
        B -. DQ failures .-> Q
    end

    subgraph LB["Databricks Lakebase (Postgres): Gold layer"]
        PG[("hc_gold.*<br/>star schema, aggregates, views")]
    end

    SQL -- "JDBC watermark" --> BATCH
    API --> BATCH
    FILES --> BATCH
    CDC --> STREAM
    BATCH -- "01_bronze_batch_jdbc" --> B
    STREAM -- "01_bronze_stream_cdc" --> B
    S -- "03_gold<br/>Silver CDF → keyed recompute → upsert" --> PG
    PG --> APPS[Care / billing apps, APIs]
    PG --> BI["Databricks SQL (UC database catalog), dashboards"]
```

| Component | Technology |
|---|---|
| Source | SQL Server 2016+ / Azure SQL DB / Azure SQL MI with CDC enabled |
| Batch ingestion | Spark JDBC with an incremental watermark (`modified_at`) |
| Streaming ingestion | SQL Server CDC table functions polled over JDBC, **or** the Debezium connector feeding Kafka / Event Hubs |
| Lakehouse storage | Delta Lake tables in Unity Catalog for Bronze and Silver, with Change Data Feed on Silver |
| Processing | Structured Streaming + `foreachBatch` + Delta `MERGE` (optional Lakeflow Declarative Pipeline version included) |
| Gold layer and serving | Databricks Lakebase (Postgres), OAuth database credentials, Postgres `COPY` into staging + `INSERT … ON CONFLICT` |
| Orchestration | Lakeflow Jobs, defined in a Databricks Asset Bundle (`databricks.yml`) |

---

## Healthcare data model

### Source (OLTP, SQL Server schema `hc`)

```mermaid
erDiagram
    payers ||--o{ patients : insures
    payers ||--o{ claims : adjudicates
    facilities ||--o{ providers : employs
    facilities ||--o{ encounters : hosts
    patients ||--o{ encounters : has
    providers ||--o{ encounters : attends
    encounters ||--o{ diagnoses : "coded with (ICD-10)"
    encounters ||--o{ procedures : "performed (CPT)"
    encounters ||--o{ prescriptions : orders
    encounters ||--o{ lab_results : "results (LOINC)"
    encounters ||--o| claims : billed
```

| Table | Key | Description |
|---|---|---|
| `payers` | payer_id | Insurance plans: commercial, Medicare, Medicaid, self-pay |
| `facilities` | facility_id | Hospitals, clinics, urgent care |
| `providers` | provider_id | Clinicians, each with an NPI and specialty |
| `patients` | patient_id | Demographics, MRN, coverage (**SCD Type 2** in Silver and Gold) |
| `encounters` | encounter_id | Inpatient, outpatient, ED and telehealth visits (**SCD Type 2** in Silver) |
| `diagnoses` | diagnosis_id | ICD-10 codes per encounter (primary and secondary) |
| `procedures` | procedure_id | CPT codes per encounter |
| `prescriptions` | prescription_id | Medication orders (NDC) |
| `lab_results` | lab_result_id | LOINC lab results with reference ranges |
| `claims` | claim_id | Billed, allowed and paid amounts, status, denial reason (**SCD Type 2** in Silver) |

Every table has `modified_at DATETIME2` (UTC). The batch watermark and the change ordering both depend on it.

### Gold (star schema, stored in Lakebase `hc_gold`)

```mermaid
erDiagram
    dim_patient ||--o{ fact_encounter : patient_sk
    dim_provider ||--o{ fact_encounter : provider_id
    dim_facility ||--o{ fact_encounter : facility_id
    dim_date ||--o{ fact_encounter : admit_date_key
    dim_payer ||--o{ fact_claim : payer_id
    fact_encounter ||--o{ fact_claim : encounter_id
    fact_encounter ||--o{ fact_lab_result : encounter_id
    fact_encounter ||--o{ fact_prescription : encounter_id
```

| Gold table | Grain | Notes |
|---|---|---|
| `dim_patient` | patient version | SCD2: `patient_sk`, `effective_from/to`, `is_current`. Phone, email and street address are left out. |
| `dim_provider`, `dim_facility`, `dim_payer`, `dim_date` | one row per member | `dim_date` runs from 2015 to 2035 |
| `fact_encounter` | encounter | LOS, primary ICD-10, diagnosis and procedure counts, billed and paid totals, point-in-time `patient_sk` |
| `fact_claim` | claim | days to payment, denial flag |
| `fact_lab_result` | lab result | abnormal flag (L/H/N) |
| `fact_prescription` | prescription | days supply |
| `agg_daily_census` | day × facility | admissions, discharges, inpatient census |
| `agg_readmissions_monthly` | month × facility | 30-day readmission rate |
| `agg_payer_claims_monthly` | payer × month | billed, allowed and paid totals, denial rate, average days to pay |

Lakebase adds app-facing views: `vw_patient_current`, `vw_patient_360` and `vw_open_inpatients`.

---

## Medallion layers

| Layer | Table type | What happens | Code |
|---|---|---|---|
| **Bronze** | append-only Delta | Raw source rows plus `_op` (INSERT/UPDATE/DELETE/UPSERT/SNAPSHOT), `_source_ts`, `_lsn`, `_ingest_ts`, `_ingest_mode`, `_batch_id`. Nothing is ever updated, so it is a full audit trail and replay source. | `01_bronze_*` |
| **Silver** | Delta + CDF | Cleansing (casing, gender codes, zip, phone), DQ rules with a quarantine table, de-duplication, CDC applied in order. `patients`, `encounters` and `claims` keep SCD2 version history; the other tables hold the latest state (SCD1). Gold reads the current version. | `02_silver`, `CLEANSE_RULES` / `DQ_RULES` in `common/config` |
| **Gold** | Lakebase Postgres tables (`hc_gold`) | Star schema and aggregates as SQL models over Silver, computed in Spark. Each micro-batch recomputes only the keys that changed and writes them to Postgres through staging → `INSERT … ON CONFLICT` / `DELETE`, in one transaction per table. Rows whose `_row_hash` did not change are not rewritten. | `03_gold`, `common/gold_models`, `common/lakebase`, `sql/lakebase` |

---

## Batch vs streaming

```mermaid
flowchart TB
    subgraph BATCH["Batch job: hc-batch-medallion (daily, serverless)"]
        b0[00_setup] --> bd["00_demo_source<br/>seed (demo only)"] --> b1[01_bronze_batch_jdbc] --> b2["02_silver<br/>availableNow"] --> b3["03_gold → Lakebase<br/>availableNow"]
    end
    subgraph STREAM["Streaming job: hc-streaming-medallion (every minute, serverless)"]
        s1["01_bronze_stream_cdc<br/>changes since last run"] --> s2["02_silver<br/>availableNow"] --> s3["03_gold → Lakebase<br/>availableNow"]
    end
```

| | Batch | Streaming |
|---|---|---|
| Source read | `SELECT … WHERE modified_at >= watermark` | SQL Server CDC (`cdc.fn_cdc_get_all_changes_*`), Debezium, or the demo source's Change Data Feed |
| Sees hard deletes | No | Yes |
| Silver / Gold | same notebooks, `trigger(availableNow=True)` | same notebooks, `trigger(availableNow=True)` on a one-minute schedule |
| Typical latency | hours (schedule) | about 1–3 minutes end to end |
| Compute | serverless jobs | serverless jobs |

Serverless runs Structured Streaming with `availableNow` triggers only, so the streaming job is a one-minute schedule (`max_concurrent_runs: 1` skips a tick while a run is busy). On a workspace with classic compute you can give the tasks a job cluster and set `run_mode = streaming` instead. The three streams then run all the time with 30-second micro-batches, and the CDC poller checks every 15 seconds.

Both modes use the **same checkpoints**, so you can switch between them. Never run the two jobs at the same time.

---

## Project layout

```
lakebase_healthcare/
├── databricks.yml                         # Asset Bundle: batch, streaming and demo-activity jobs, optional DLT pipeline
├── sql/
│   ├── sqlserver/
│   │   ├── 01_create_source_schema.sql    # OLTP healthcare schema
│   │   ├── 02_seed_data.sql               # synthetic data (200 patients, ~600 encounters ...)
│   │   ├── 03_enable_cdc.sql              # CDC + read-only login for Databricks
│   │   └── 04_simulate_activity.sql       # proc generating inserts/updates/deletes
│   └── lakebase/
│       └── 01_create_gold_schema.sql      # Gold layer: Postgres tables, indexes, views
└── notebooks/
    ├── common/
    │   ├── config.py                      # widgets, data model, DQ/cleanse rules, Gold specs
    │   ├── medallion_lib.py               # Bronze/Silver/Gold merge functions (SCD1, SCD2, keyed merge)
    │   ├── gold_models.py                 # Gold SQL models
    │   └── lakebase.py                    # OAuth credential + Gold upsert into Postgres
    ├── 00_setup.py                        # catalog, Bronze/Silver schemas and tables (CDF on), control tables
    ├── 00_demo_source.py                  # Delta stand-in for SQL Server: seed + simulated activity
    ├── 01_bronze_batch_jdbc.py            # BATCH ingestion
    ├── 01_bronze_stream_cdc.py            # STREAMING ingestion (CDC poll | Debezium | demo change feed)
    ├── 02_silver.py
    ├── 03_gold.py                         # Silver -> Gold, written straight into Lakebase
    └── dlt/medallion_declarative_pipeline.py   # optional declarative version
```

---

## Setup

### Quick start without SQL Server (demo source)

The bundle defaults to `source_system = demo`. `00_demo_source` builds `<catalog>.demo_source.*`, Delta tables with the same columns as the SQL Server `hc` schema and Change Data Feed on, and loads the same synthetic data as `02_seed_data.sql`. The batch job extracts them by watermark, and the streaming job reads their change feed as CDC (`cdc_source = demo_cdf`). Silver and Gold work exactly as with SQL Server.

1. Create the Lakebase instance (step 3 below).
2. Deploy the bundle (step 4) and run `hc-batch-medallion`.
3. For changes, run `hc-demo-activity`. Each round adds a patient and encounters, discharges and bills earlier encounters, adjudicates claims, moves a patient (a new SCD2 version) and deletes a diagnosis. Then run or unpause `hc-streaming-medallion`.

Skip steps 1 and 2 below in this mode. To switch to a real SQL Server, set the bundle variables `source_system: sqlserver` and `cdc_source: sqlserver_cdc`.

### 1. SQL Server source

Run these scripts in order in SSMS or Azure Data Studio:

1. `sql/sqlserver/01_create_source_schema.sql`
2. `sql/sqlserver/02_seed_data.sql`
3. `sql/sqlserver/03_enable_cdc.sql`. Start SQL Server Agent first; Azure SQL DB does not need it. **Change the password** in this script.
4. `sql/sqlserver/04_simulate_activity.sql`. This creates the simulator procedure.

Your Databricks compute must be able to reach the server on port 1433. Use VNet injection or peering, Private Link, or a firewall rule for the workspace's egress IPs.

### 2. Secrets

```bash
databricks secrets create-scope healthcare
databricks secrets put-secret healthcare sqlserver-host       --string-value myserver.database.windows.net
databricks secrets put-secret healthcare sqlserver-database   --string-value HealthcareOLTP
databricks secrets put-secret healthcare sqlserver-user       --string-value databricks_reader
databricks secrets put-secret healthcare sqlserver-password   --string-value '<password>'
# optional
databricks secrets put-secret healthcare sqlserver-port           --string-value 1433
databricks secrets put-secret healthcare kafka-bootstrap-servers  --string-value broker:9092
databricks secrets put-secret healthcare kafka-sasl-jaas-config   --string-value '<jaas config>'
```

Lakebase needs **no** password secret. The notebooks generate a short-lived OAuth token for whoever runs the job.

### 3. Lakebase instance

1. In the workspace, go to **Compute → Lakebase Postgres → Create database instance**. Name it `hc-lakebase`; the smallest capacity is enough for the demo.
2. The default database `databricks_postgres` is used. Change it with the `lakebase_database` parameter.
3. If the jobs run as a **service principal**, create its Postgres role. The SQL is in the header of `sql/lakebase/01_create_gold_schema.sql`.
4. Optionally, **register the database in Unity Catalog** (Catalog Explorer → Add → Database catalog). That lets you query Lakebase tables from Databricks SQL as well.

If you use a Lakebase project or instance that the `w.database.*` SDK calls cannot find, set the `lakebase_host` and `lakebase_user` widgets. Then adapt `lakebase_conn_info()` in `notebooks/common/lakebase.py` to your credential API.

### 4. Deploy the code

You have two options:

- **Option A: Asset Bundle (recommended)**
  ```bash
  cd lakebase_healthcare
  databricks bundle validate
  databricks bundle deploy -t dev
  ```
  Set your workspace `host` and `catalog` under `targets.dev` in `databricks.yml`. On a Default Storage workspace, create new catalogs in Catalog Explorer, or use the built-in `workspace` catalog.
- **Option B: Git folder.** In the workspace, go to **Workspace → Create → Git folder**, paste this repository URL, then open `lakebase_healthcare/notebooks` and run the notebooks directly.

---

## Run the pipelines

### Initial load (batch)

Run the job `hc-batch-medallion`, or run these notebooks in order with `run_mode = batch`:

| Step | Notebook | Result |
|---|---|---|
| 1 | `00_setup` | catalog `healthcare` with schemas `bronze`, `silver`, `ops` |
| 2 | `01_bronze_batch_jdbc` | full extract on the first run, incremental after that |
| 3 | `02_silver` | cleansed Silver, plus 2 rows quarantined from the seed data |
| 4 | `03_gold` | Postgres `hc_gold` created and the star schema loaded into it, plus row counts |

### Continuous (streaming)

1. Run `hc-streaming-medallion` once, or unpause its schedule. It starts with `start_from = latest`, so it picks up changes made after its first run.
2. Generate traffic. With SQL Server:
   ```sql
   EXEC hc.usp_simulate_activity @new_encounters = 10;
   ```
   With the demo source, run the job `hc-demo-activity`, or unpause its five-minute schedule.
3. After one to three minutes the changes appear in Bronze, Silver, and then Gold in Lakebase.

To use **Debezium/Kafka** instead of polling, set the job parameter `cdc_source = kafka_debezium`. The connector settings it expects are listed in `01_bronze_stream_cdc`.

To run the **declarative pipeline** instead of notebooks 02 and 03, start `hc-declarative-medallion`. It writes to the `hc_dlt` schema. Triggered mode is batch; continuous mode is streaming.

---

## Verify and demo

Databricks SQL:

```sql
-- Bronze: where did changes come from?
SELECT _ingest_mode, _op, count(*) FROM healthcare.bronze.claims GROUP BY ALL;

-- Silver: SCD2 history for a patient who moved
SELECT patient_id, city, zip_code, effective_from, effective_to, is_current
FROM healthcare.silver.patients WHERE patient_id = 17 ORDER BY effective_from;

-- Silver: claim adjudication trail and encounter status changes (SCD2)
SELECT claim_id, claim_status, paid_amount, effective_from, effective_to, is_current
FROM healthcare.silver.claims WHERE claim_id = 601 ORDER BY effective_from;
SELECT encounter_id, status, discharge_ts, effective_from, is_current
FROM healthcare.silver.encounters WHERE encounter_id = 601 ORDER BY effective_from;

-- Data quality
SELECT * FROM healthcare.ops.dq_quarantine;

-- Pipeline state
SELECT * FROM healthcare.ops.watermarks;
SELECT * FROM healthcare.ops.cdc_offsets;
```

Gold, in Lakebase (psql, the Lakebase SQL editor, or any Postgres client):

```sql
SELECT * FROM hc_gold.agg_readmissions_monthly ORDER BY discharge_month DESC;
SELECT * FROM hc_gold.vw_patient_360 ORDER BY lifetime_billed DESC LIMIT 10;
SELECT * FROM hc_gold.vw_open_inpatients;
SELECT max(_gold_updated_at) FROM hc_gold.fact_encounter;   -- freshness
```

---

## Design notes

- **Idempotent, replayable.**
  - Bronze is append-only.
  - Silver MERGE applies a change only when it is newer, by `(_source_ts, _lsn)`.
  - Gold re-derives current state per key instead of replaying events.
  - A retried micro-batch therefore never corrupts data.
- **Ordering.** `_source_ts` is the source `modified_at` in UTC. CDC rows add `_lsn`, the start LSN plus seqval as fixed-width hex, as a tie-breaker. When a batch row and a CDC row have the same timestamp, the CDC row wins.
- **SCD2 in Silver** (`patients`, `encounters`, `claims`; set by `scd` in `SOURCE_TABLES`).
  - Gold models read only the current version through `{cur_<table>}`. `dim_patient` reads every version.
  - If you change a table's `scd` later, stop the streaming job and rerun `00_setup`. It rebuilds that Silver table from Bronze.
- **Patient versions.**
  - A new version is created only when a tracked attribute changes; the row hash excludes `modified_at`.
  - The first version starts at `1900-01-01`, so historical encounters always resolve a `patient_sk`.
  - A DELETE closes the current version.
- **Incremental Gold.**
  - The Silver Change Data Feed says which keys changed. For example, a new diagnosis recomputes only its `fact_encounter` row.
  - Pre-images are included, so moving a claim to another encounter refreshes both encounters.
  - Aggregates are small and are fully recomputed when their inputs change.
- **Gold lives only in Lakebase.** There is no Delta copy of Gold, so it is stored once.
  - Apps read it with millisecond latency; the views in `sql/lakebase` serve common lookups.
  - Analysts query it from Databricks SQL by registering the Lakebase database in Unity Catalog (Catalog Explorer → Add → Database catalog).
  - Trade-off: large BI scans and ML feature reads now hit Postgres. Size the Lakebase capacity for that, or add readable secondaries.
- **Minimal Postgres writes.** The upsert updates a row only when its `_row_hash` differs, so unchanged rows are never rewritten.
- **PHI minimization.** Direct identifiers (phone, email, street address) stay in Silver. Gold in Lakebase holds only what analytics and apps need.

---

## Production checklist

- Run the jobs as a **service principal**. Grant it `USE CATALOG`, `CREATE SCHEMA`, and `MODIFY` on `healthcare`, plus a Lakebase Postgres role.
- Apply Unity Catalog **row filters and column masks** to PHI columns in Silver, for example to mask `phone`, `email` and `date_of_birth` for non-clinical groups.
- Large source tables: add `partitionColumn`, `lowerBound`, `upperBound` and `numPartitions` to the JDBC read in `01_bronze_batch_jdbc`.
- CDC retention defaults to 3 days. If the stream is down longer than that, run the batch job to catch up, then restart the stream.
- Hard deletes need CDC. The watermark extract cannot see them.
- Enable predictive optimization or schedule `OPTIMIZE` for Bronze and Silver, and set a Bronze retention policy. In Lakebase, watch table bloat and index health on the Gold tables.
- Add job alerts (on failure, and streaming backlog through the Spark UI or system tables) and Lakebase monitoring.
- Turn on Lakebase high availability (readable secondaries) for app traffic. Keep `03_gold` on the read-write endpoint.

---

## Troubleshooting

| Symptom | Fix |
|---|---|
| `Login failed` / timeout reaching SQL Server | Check network path to port 1433, firewall rules, and the `sqlserver-*` secrets |
| `Invalid object name 'cdc.fn_cdc_get_all_changes_hc_x'` | CDC is not enabled for the table. Rerun `03_enable_cdc.sql` |
| CDC error 313 or *insufficient number of arguments* | The stored LSN is older than CDC retention. Run the batch job, then delete that table's row from `ops.cdc_offsets` |
| `password authentication failed` (Lakebase) | The identity has no Postgres role. See the header of `sql/lakebase/01_create_gold_schema.sql` |
| `column ... does not exist` in Postgres | The Gold model and the Lakebase DDL drifted. Keep `gold_models.py` and `01_create_gold_schema.sql` in sync |
| Stream fails after a schema change | Rerun `00_setup` with `reset=yes` (dev only) or add the column to the tables, then clear the affected checkpoint folder under `/Volumes/healthcare/ops/checkpoints/` |
