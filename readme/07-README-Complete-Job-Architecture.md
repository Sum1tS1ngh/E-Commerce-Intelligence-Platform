# 7 · Complete Job Architecture — how everything runs and how to schedule it

One job orchestrates the entire platform end to end: all three ingestions, the ELT pipeline, and the dashboard refresh.

| Property | Value |
| --- | --- |
| Job name | `Complete Job Architecture` |
| Job id | `190657384361773` |
| Runs as | `smitsingh019@gmail.com` (owner) |
| Concurrency | max 1 run at a time (queued) · performance-optimized
| Current schedule | **Manual** (no cron attached — every run so far was a successful one-time run) |

---

## 7.1 Task graph (what runs, in what order)

```text
                        ┌──────────────────────────────┐
                        │   _ingest_volume_files       │  Notebook task
                        │   source3_bronze_ingestion   │  (4 Olist CSVs → Bronze)
                        └───────────────┬──────────────┘
   ┌────────────────────────────┐                    │
   │   ingest_postgresql        │  Pipeline task       │
   │   neon_postgres_to_bronze  │  (4 Neon tables → Bronze)│
   └───────────────┬────────────┘                    │
                   │                                   │
   ┌────────────────────────────┐                    │      the first three run in
   │   ingest_salesforce         │  Pipeline task       │  PARALLEL (no dependencies
   │   Salesforce pipeline       │  (Contact → Bronze)  │  between each other)
   └───────────────┬────────────┘                    │
                   └───────────────┬───────────────────┘
                                   ▼  waits for ALL THREE
                        ┌──────────────────────────────┐
                        │   silver_and_gold_pip        │  Pipeline task
                        │   olist_tranformation        │  (Bronze → Silver → Gold,
                        │                              │   20 MVs, 28 checks)
                        └───────────────┬──────────────┘
                                        ▼  waits for success
                        ┌──────────────────────────────┐
                        │   Dashboard_refresh          │  Dashboard task
                        │   E-Commerce dashboard       │  (emails snapshot of the
                        │   (subscription)              │   dashboard to subscribers)
                        └──────────────────────────────┘
```

## 7.2 Task-by-task table

| # | Task key | Type | Runs what | Depends on |
| --- | --- | --- | --- | --- |
| 1 | `_ingest_volume_files` | Notebook | `source3_bronze_ingestion` (volume CSVs → 4 bronze tables) | — |
| 2 | `ingest_postgresql` | Pipeline | `neon_postgres_to_bronze` | — |
| 3 | `ingest_salesforce` | Pipeline | `Salesforce` pipeline | — |
| 4 | `silver_and_gold_pip` | Pipeline | `olist_tranformation` (Bronze → Silver → Gold) | tasks 1, 2, 3 (ALL_SUCCESS) |
| 5 | `Dashboard_refresh` | Dashboard subscription | emails `E-Commerce dashboard` snapshot | task 4 |

**Failure behavior:** every task runs only `run_if: ALL_SUCCESS` — if any of the three ingestions fails, `silver_and_gold_pip` never starts, and the dashboard email is never sent with stale Gold data. A full run takes roughly 6–8 minutes in practice.

---

## 7.3 Different ways to schedule (options)

The job is currently **manual**. These are the ways to make it (or parts of it) run automatically:

| Way | How | Best for |
| --- | --- | --- |
| **1 · Cron schedule on the job** | Jobs UI → job → **Schedule** → add (e.g. daily 06:00, Quartz cron `0 0 6 * * *` with timezone). Add email/webhook notifications optionally. | The normal choice: whole pipeline refreshes daily before business hours |
| **2 · File arrival trigger** | Jobs UI → job → **Add trigger** → File arrival → point at a cloud/volume path (e.g. new CSVs landing in the volume). | When new source files, not the clock, should start the run |
| **3 · Run-after-another-job trigger** | Add trigger → **Run when job finishes** → pick `neon_postgres_to_bronze job` or `Salesforce job`. | Chaining the master job after a source-sync job completes |
| **4 · Separate schedules per source** | Give the standalone jobs `neon_postgres_to_bronze job` (id 1099067024772646) and `Salesforce job` (id 483978920894819) their own crons (e.g. hourly), while the master job runs daily. | Frequent source syncs without re-running the full ELT every time — SDP MVs refresh incrementally on the daily run |
| **5 · REST API / CLI** | `databricks jobs run-now 190657384361773` for ad-hoc runs from scripts/CI, or `databricks jobs create/update` with a `schedule` block for automation-managed scheduling. | Scripting, CI/CD, or running after an upstream process |
| **6 · Continuous pipeline mode** | `olist_tranformation` also supports **Continuous** mode (Pipelines UI), where it processes changes as they arrive instead of triggered updates. | Near-real-time Gold; heavier compute since the pipeline never stops — not used today by design |

> **Note:** the managed ingestion pipelines (`neon_postgres_to_bronze`, `Salesforce`) can also be started on their own from the Pipelines UI, and their Lakeflow Connect connections handle their own change tracking.

---

## 7.4 How to run the full platform right now

1. **Jobs UI** → `Complete Job Architecture` → **Run now** (all 5 tasks in the graph above)
2. Or one CLI call: `databricks jobs run-now 190657384361773`
3. Verify: Jobs → last run all green · then check `ecommerce_analytics.gold.gold_validation_results` (28 PASS) and open the dashboard

Back to the [top-level README](#file-1426345317376378).
