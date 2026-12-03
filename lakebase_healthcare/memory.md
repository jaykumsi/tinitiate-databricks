# Memory: project facts, decisions and lessons

What someone picking up this project needs to know, beyond what the code shows.
Procedures are in [skills.md](skills.md). Last updated: 2026-12-02.

---

## Environment

| Item | Value |
|---|---|
| Workspace | `https://dbc-f7063496-436c.cloud.databricks.com` (AWS, us-west-2) |
| Compute | **Serverless only.** Classic clusters are rejected. |
| Catalog | `workspace` (built in). New catalogs can only be created in the UI on this Default Storage account. |
| UC schemas | `workspace.demo_source`, `bronze`, `silver`, `ops` |
| Lakebase instance | `hc-lakebase`, CU_1, Postgres 16, database `databricks_postgres` |
| Gold schemas in Postgres | `hc_gold` (tables and views), `hc_gold_stage` (staging for upserts) |
| Bundle target | `dev` (development mode: job names start with `[dev <user>]`) |
| Jobs | `hc-batch-medallion`, `hc-streaming-medallion`, `hc-demo-activity`, pipeline `hc-declarative-medallion` (optional) |
| Repo | `github.com/jaykumsi/tinitiate-databricks`, branch `main` |

The starter SQL warehouse cannot start: serverless SQL is turned off in the workspace's warehouse settings.
Use jobs or the Lakebase SQL editor instead.

---

## Design decisions

1. **Gold lives only in Lakebase.** No Delta copy of Gold, to avoid storing it twice.
   - `03_gold` computes Gold in Spark and upserts into Postgres. `04_publish_lakebase` was removed.
   - Trade-off: large BI and ML scans hit Postgres. Size the instance or add a readable secondary.
   - Analysts can query Gold from Databricks SQL by registering Lakebase as a UC database catalog.
2. **Bronze and Silver stay in Delta.** Silver's Change Data Feed drives Gold's keyed recompute,
   Spark does the cleansing and SCD2 work, and PHI (phone, email, address) stays governed in Unity Catalog.
3. **Demo source instead of SQL Server** (`source_system = demo`). Delta tables in `demo_source` mirror the
   SQL Server `hc` schema, and their Change Data Feed stands in for CDC (`cdc_source = demo_cdf`).
   Silver and Gold are unchanged.
4. **Near real time = every-minute job.** Serverless only allows `availableNow` streaming triggers, so
   `hc-streaming-medallion` runs Bronze → Silver → Gold in `run_mode = batch` on a one-minute schedule.
   Measured delay: 1 to 3 minutes. Continuous jobs can't be used, because they don't allow task dependencies.

---

## Lessons learned (serverless and Lakebase)

| Symptom | Cause | Fix in the code |
|---|---|---|
| `Only serverless compute is supported in the workspace` | Classic job cluster in the bundle | Tasks have no cluster, so they use serverless |
| `df.cache()` / `persist()` errors | Caching not supported on serverless | `try_persist` / `try_unpersist` in `medallion_lib` |
| `UNSUPPORTED_DATA_SOURCE_WRITE` writing to Postgres | Spark `format("jdbc")` writes are blocked on serverless | `copy_df_to_pg` streams rows with Postgres `COPY` (`common/lakebase.py`) |
| `STREAMING_CONNECT_SERIALIZATION_ERROR ... cannot pickle '_thread.lock'` | foreachBatch functions are pickled; a cached `WorkspaceClient` holds a lock | Client created per call; batch mode uses the token fetched on the driver |
| Streaming run "succeeds" but changes never reach Gold | An `availableNow` run with no new data commits no offset, so `startingVersion = latest` moved forward on the next run | Start version pinned in `ops.cdc_offsets` (`demo_cdf.<table>`) on the first run |
| `CREATE CATALOG` fails: "Metastore storage root URL does not exist" | Default Storage account | Use the `workspace` catalog, or create catalogs in Catalog Explorer |
| Lakebase create fails: "exhausted your available credits" | Trial credits used up | A payment method was added. It took a minute or two to take effect. |

---

## Known gaps

- Batch (watermark) extraction cannot see hard deletes. One diagnosis deleted before the CDF fix
  (diagnosis 10002, encounter 2) is still counted in Gold.
- The CDC LSN for the demo source is the Delta commit version, formatted `0x` + 20 digits. It is only
  comparable with other demo rows, not with real SQL Server LSNs.
- Nothing runs as a service principal yet. Jobs run as the deploying user, and Lakebase uses that user's
  Postgres role (created automatically for the instance creator).

---

## Cost notes

- Lakebase CU_1 is billed while running: stop it between sessions.
- Each job run uses serverless compute. Keep schedules paused unless demoing.

---

## Presentation

An 8-slide manager deck, "Healthcare Data Platform on Databricks Lakebase", exists as a private
claude.ai artifact: https://claude.ai/artifact/DG4JTizdX9gTKnCfHZVXx9 (share it from its Share menu).
Slide 2 is the architecture diagram, in the same layout as the sample slides in `images/`. Slide 5 compares
three options for where Gold lives; option 2, Gold only in Lakebase, is the recommendation.
