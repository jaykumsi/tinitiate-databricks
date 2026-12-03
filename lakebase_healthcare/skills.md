# Skills: how to work on this project

Step-by-step procedures for the Healthcare Lakebase medallion project. Each skill says when to use it,
the commands, and how to check the result. Background facts and decisions are in [memory.md](memory.md).

All commands run from `lakebase_healthcare/` with the Databricks CLI signed in to the dev workspace.

---

## 1. Sign in to the workspace

**When:** first time on a machine, or when CLI calls fail with an auth error.

```bash
databricks auth login --host https://dbc-f7063496-436c.cloud.databricks.com --profile DEFAULT
databricks current-user me          # check: shows your user, "active": true
```

The login opens a browser. Credentials are saved in `~/.databrickscfg`.

---

## 2. Deploy code changes

**When:** after editing any notebook, SQL file or `databricks.yml`.

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
```

Deploy uploads the notebooks and creates or updates the jobs. It does not run anything.
Schedules stay paused.

---

## 3. Initial load (batch)

**When:** the first run, after a reset, or to catch up rows the streaming job missed.

```bash
databricks bundle run hc_batch_medallion -t dev
```

Tasks: `setup` → `demo_source_seed` → `bronze_batch_jdbc` → `silver` → `gold_lakebase`.
It takes about 10 to 15 minutes on serverless. Expected Gold counts after the first run:
200 patients, 600 encounters, 600 claims, 1,200 lab results, 400 prescriptions.

Batch reads by `modified_at` watermark, so it **cannot see hard deletes**.

---

## 4. Show changes flowing to Lakebase (demo)

**When:** demonstrating near-real-time updates.

```bash
databricks bundle run hc_streaming_medallion -t dev   # first run only: pins the starting point
databricks bundle run hc_demo_activity -t dev         # one round of inserts, updates, an SCD2 move, a delete
databricks bundle run hc_streaming_medallion -t dev   # carries the changes to Lakebase (about 2-3 min)
```

For a hands-off demo, unpause the schedules in the Jobs UI instead: `hc-demo-activity` every 5 minutes,
`hc-streaming-medallion` every minute. **Pause them again afterwards**, because each run costs money.

What one activity round changes, and where to see it in Gold:

| Source change | Check in Lakebase |
|---|---|
| New patient | `hc_gold.dim_patient` gains a row |
| 5 new OPEN encounters, each with a diagnosis | `fact_encounter` rows with `status = 'OPEN'`, `diagnosis_count = 1` |
| Up to 3 earlier OPEN encounters discharged and billed | `status = 'DISCHARGED'`, new `fact_claim` rows `SUBMITTED` |
| Up to 5 SUBMITTED claims adjudicated | `fact_claim.claim_status` = `PAID` / `DENIED` |
| A patient moves house | 2 rows in `dim_patient` for that patient: old one closed, new one `is_current` |
| A secondary diagnosis deleted | that encounter's `diagnosis_count` drops by 1 |

---

## 5. Query Lakebase from a laptop

**When:** checking Gold without opening the workspace.

```bash
pip install "psycopg[binary]"
TOKEN=$(databricks database generate-database-credential \
  --json '{"request_id":"check","instance_names":["hc-lakebase"]}' -o json | python -c "import sys,json;print(json.load(sys.stdin)['token'])")
HOST=$(databricks database get-database-instance hc-lakebase -o json | python -c "import sys,json;print(json.load(sys.stdin)['read_write_dns'])")
```

```python
import os, psycopg
c = psycopg.connect(host=os.environ["HOST"], port=5432, dbname="databricks_postgres",
                    user="<your Databricks user name>", password=os.environ["TOKEN"], sslmode="require")
print(c.execute("SELECT count(*) FROM hc_gold.fact_encounter").fetchone())
```

The token lasts about an hour. The Lakebase SQL editor in the workspace works too.

---

## 6. Find out why a job task failed

**When:** a run ends `FAILED`.

```bash
databricks jobs list-runs --job-id <job id> --limit 1 -o json            # latest run id
databricks jobs get-run <run id> --include-history -o json               # task run ids and states
databricks jobs get-run-output <task run id> -o json                     # "error" and "error_trace"
```

Job ids: `databricks bundle summary -t dev`.

---

## 7. Rerun only the failed task

**When:** earlier tasks succeeded, and you fixed and redeployed the failing notebook.

```bash
databricks bundle deploy -t dev
databricks jobs repair-run --json '{"run_id": <run id>, "rerun_tasks": ["gold_lakebase"]}'
# a second repair of the same run also needs "latest_repair_id": <id from the previous repair>
```

---

## 8. Save money between sessions

**When:** you are done for the day.

1. Make sure all job schedules are paused.
2. Stop the Lakebase instance: **Compute → Lakebase Postgres → hc-lakebase → Stop**. Start it again before the next run.

---

## 9. Switch to a real SQL Server

**When:** moving off the demo source.

1. Run the scripts in `sql/sqlserver/` on the server, including `03_enable_cdc.sql`.
2. Create the `healthcare` secret scope and its keys (README, Setup step 2).
3. In `databricks.yml`, set `source_system: sqlserver` and `cdc_source: sqlserver_cdc`.
4. Deploy, then run skill 3. The workspace must be able to reach the server on port 1433.

---

## 10. Reset everything (dev only)

**When:** you want a clean rebuild.

1. Run `00_setup` with `reset = yes`. This drops `bronze`, `silver` and `ops`, including the checkpoints.
2. Drop `<catalog>.demo_source` if you also want fresh source data.
3. In Lakebase: `DROP SCHEMA hc_gold CASCADE; DROP SCHEMA hc_gold_stage CASCADE;`
4. Run skill 3.
