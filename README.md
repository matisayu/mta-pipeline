# MTA Real-Time Pipeline

A data engineering project on Azure that captures the MTA's real-time subway feed and builds toward a reliability scorecard: actual versus scheduled service for the N train, by station and time of day.

The feed only shows the present moment, so anything not saved is lost. The first milestone is therefore a durable, monitored collector that saves every snapshot permanently. Processing is built on top of that raw history.

## First results

One week of the N train, Nov 30 to Dec 6, 2026:

- Riders waited about **1.8 minutes longer** than scheduled on an average weekday, and 2.7 on the worst day, Friday Dec 4.
- **90.8%** of scheduled weekday trips ran (81.5% under their exact trip id).
- The feed's prediction was within a minute of the train **90%** of the time one minute out, **59%** at five minutes and **45%** at ten.
- 99.8% of expected snapshots were captured.

These are one week of data with planned service changes on every day, and this project's own definitions, not official MTA metrics.

![Draft dashboard built from the gold tables](docs/images/dashboard.png)

## Architecture

```mermaid
flowchart LR
    feed[MTA GTFS-Realtime<br>NQRW feed] -->|every 30 s| fn[Azure Function]
    static[MTA static schedule] -->|hourly| fn
    fn --> bronze[(ADLS Gen2<br>bronze, raw)]
    bronze --> silver[(silver<br>runs, arrivals, schedule match)]
    silver --> gold[(gold<br>headways, wait, delivery, accuracy)]
    gold --> dash[Dashboard]
```

Running today: the collector and the schedule archive in Azure. Silver, gold and the job tasks run and are tested locally. The Databricks workspace and Unity Catalog exist, but no job has run on a cluster yet, and the dashboard is a local draft.

Application Insights collects the Function's logs. A log alert emails the owner if no snapshot has been saved for 15 minutes.

## Key design decisions

| Decision | Reason |
|---|---|
| Write each snapshot straight to storage, no message broker | Saving to storage is what makes data permanent. A broker adds cost and a place for data to expire. |
| Bronze is raw and append-only | Raw protobuf bytes with no filtering. One blob per snapshot, never overwritten, so replay and reprocessing are always possible. |
| Hive-style folders (`dt=`, `hour=`) | Spark can skip whole days and hours when reading. |
| Separate Terraform roots for the lake and the collector | The collector can be destroyed and rebuilt without any path to the data. |
| Delete lock, `prevent_destroy`, 30 day soft delete on the lake | Three independent guards against deleting the only copy of the data. |
| Managed identity, no keys or connection strings in code | The Function gets Blob Data Contributor on the lake only. |
| Freshness alert on a log line | Fires for any failure mode: the Function stopped, the feed is down, or writes fail. |

## Data layout

```
bronze/feed=nyct-gtfs-nqrw/dt=YYYY-MM-DD/hour=HH/YYYYMMDDTHHMMSSZ_<sha8>.pb
```

Times are UTC. Each blob carries metadata: fetch time, feed header timestamp, entity count, SHA-256 and collector version. Duplicate snapshots (an unchanged feed) are kept and removed later in silver.

The static GTFS schedule is archived too, because the schedule changes and old versions cannot be rebuilt:

```
bronze/static_gtfs/source=<subway|subway-supplemented>/dt=YYYY-MM-DD/<content-hash>.zip
```

A second timer Function checks both schedule files every hour and saves a version only when the files inside change. The MTA rebuilds the supplemented zip hourly with identical files, so the hash covers each file's contents, not the zip bytes. The zip is stored as downloaded, and the blob metadata records the source's `Last-Modified` time.

## Repository layout

| Path | Contents |
|---|---|
| `function_app.py`, `host.json` | The Azure Function and its runtime configuration |
| `ingest/` | Feed fetching, metadata, the lake writer, the static schedule archiver, and a local command line tool |
| `silver/` | Snapshot decoding with the MTA extensions, prediction runs, arrival inference, schedule matching and data quality checks |
| `gold/` | Time buckets, headways, expected wait, schedule adherence, service delivered, gaps and bunching, run times and capture quality |
| `proto/` | The MTA extension proto and the script that regenerates its Python module |
| `dashboard/` | Draft of the dashboard as one HTML file: `python -m dashboard.preview data/week/silver data/week/gold data/preview/dashboard.html` |
| `spark_jobs/` | Silver and gold on Spark and the job tasks, checked against pandas: `python -m spark_jobs.run_local data/week 2026-11-27 2026-12-08` |
| `databricks.yml`, `resources/` | Databricks job definition (not yet run on a cluster) |
| `infra/data/` | Terraform for the data lake (storage account, medallion containers, delete lock) |
| `infra/collector/` | Terraform for the Function, logs, identity role and alert |
| `infra/unity/` | Terraform for Unity Catalog access to the lake |
| `infra/databricks/` | Terraform for the Databricks workspace and its lake access |
| `infra/bootstrap.sh` | One-time creation of the Terraform remote state storage |
| `tests/` | Unit tests |
| `.github/workflows/ci.yml` | Lint, tests, and Terraform format and validate |

## Local development

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
ruff check . && pytest
python -m ingest.poller --once        # fetch one snapshot and print a summary
```

Process a day of downloaded snapshots into the silver tables and run the quality checks (about 30 seconds per day):

```bash
python -m silver.run_day data/raw data/silver/dt=2026-11-27 --schedule schedule.zip
python -m gold.run_gold data/silver/dt=2026-11-27 data/gold/dt=2026-11-27

# several days: fetch snapshots and schedules, then run both layers
export LAKE_ACCOUNT_URL=https://<account>.blob.core.windows.net
python -m silver.fetch 2026-11-30 2026-12-07 data/week
python -m silver.run_day data/week/raw data/week/silver --schedule data/week/schedules
python -m gold.run_gold data/week/silver data/week/gold
```

## Deploying

1. `bash infra/bootstrap.sh` once, to create the remote state storage and `infra/backend.hcl`.
2. In `infra/data`: `terraform init -backend-config=../backend.hcl -backend-config="key=data.tfstate"`, then `plan` and `apply`.
3. In `infra/collector`: set `TF_VAR_lake_storage_account_name`, `TF_VAR_lake_resource_group_name` and `TF_VAR_alert_email`, init with `key=collector.tfstate`, then `plan` and `apply`.
4. From the repo root: `func azure functionapp publish <function-app-name> --python --build remote`.

## Notes from building it

- The Functions Python worker bundles its own protobuf runtime. `gtfs-realtime-bindings` 3.x is generated for a newer protobuf and fails to load there, so `requirements.txt` pins 2.2.0.
- Consumption plan quota can be zero for a new subscription in a given region. The collector runs in West US 2 and writes to a lake in East US 2.
- The feed omits values equal to the enum default: no `direction` means north and no `is_assigned` means false.
- The feed publishes one predicted time per stop (arrival equals departure) and it tracks when the train leaves. Arrivals therefore come from the first "stopped at" report, with the prediction as a fallback.
- A stop that leaves the feed is only counted as an arrival if its predicted time had passed. About 14% of final predictions left more than a minute early, which are trips that vanished.
- Day type comes from the schedule actually run, not the calendar weekday: Thanksgiving ran Sunday service. Planned service-change days are flagged and included, because actual service is compared with the schedule in effect.
- The schedule has one time per stop (arrival equals departure in 91% of rows), so adherence has an inherent offset of about a minute: the first "stopped" report is a median 48 seconds early and the departure estimate about 40 seconds late. Adherence is reported on both bases, and headway-based metrics, which compare like with like, are the primary measures.
- About 5% of live trips have no scheduled trip id. Most are unscheduled extra service, and some are probably scheduled trains under a different id, so service delivered is reported strictly and with likely relabelled trips included.
- Intervals that overlap a capture gap are excluded from actual and scheduled statistics alike, with the reason stored.
- The MTA drops past dates from the supplemented schedule, so each service date is matched against the version archived that day. Trips after midnight match the previous service day with the origin code plus 24 hours.

## Roadmap

- [x] Durable collector for the NQRW feed, with alerting
- [x] Archive the static GTFS schedule on every change, for time-aware joins
- [x] Silver: decode with the MTA extensions, collapse predictions into runs, infer arrivals, match the schedule in effect, check quality
- [x] Gold: headways and excess wait, adherence, service delivered, gaps and bunching, run times, prediction accuracy
- [x] Port silver and gold to PySpark and Spark SQL, matching the pandas results
- [x] Databricks job definition, one task per table
- [ ] Run on Databricks with Auto Loader and Delta tables
- [x] Dashboard draft as a local HTML page
- [ ] Power BI scorecard
- [ ] Airflow for batch loads and backfills
