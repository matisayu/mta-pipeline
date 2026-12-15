# MTA N train reliability

An Azure pipeline that saves the MTA's real-time subway feed and compares actual with scheduled service for the N train. [Case study](docs/case-study.md).

![Power BI report of N train reliability](docs/images/powerbi.png)

Nov 26 to Dec 9, 2026: **1.48 minutes** of extra wait, **92.3%** of scheduled trips run (including likely relabelled ones), **56.6%** of predictions within a minute. These use this project's definitions, not official MTA metrics.

## Architecture

```mermaid
flowchart LR
    feed[MTA real-time feed] -->|every 30 s| fn[Azure Functions]
    static[MTA schedule] -->|hourly| fn
    fn --> bronze[(bronze<br>raw, ADLS Gen2)]
    bronze --> silver[(silver)]
    silver --> gold[(gold)]
    gold --> pbi[Power BI]
```

- **Collect:** timer Functions save every feed snapshot and each new schedule version. An alert fires after 15 minutes without data.
- **Process:** a Databricks job (Auto Loader, PySpark, Spark SQL, Delta Lake, Unity Catalog) with one task per table. Its daily schedule is paused to save cost.
- **Report:** a Power BI semantic model over gold, with [DAX measures](powerbi/measures.dax).
- **Operate:** Terraform, GitHub Actions, managed identity, data health checks and [table lineage](docs/lineage.md).

## Design decisions

| Decision | Reason |
|---|---|
| No message broker | The feed is polled, and storage is what makes it permanent |
| Raw, append-only bronze | Everything downstream can be rebuilt |
| Lake in its own Terraform state, delete locked | Compute can be destroyed without risking data |
| Match each day to the schedule archived that day | The MTA drops past dates |
| Skip intervals that overlap capture gaps | A missed snapshot is not a late train |
| Skip arrivals where trips end | Nobody boards there, and the last arrival is often missed |

## Layout

| Path | Contents |
|---|---|
| `function_app.py`, `ingest/` | Collector |
| `silver/`, `gold/` | Transformations in pandas, the local reference |
| `spark_jobs/` | The same logic on Spark, checked against the reference |
| `resources/`, `databricks.yml` | Databricks job |
| `powerbi/`, `dashboard/` | Report measures and a local HTML preview |
| `orchestration/` | Airflow DAGs, tested locally |
| `validation/` | Comparison with published MTA metrics |
| `infra/` | Terraform |
| `site/` | Web page hosting the report |

## Run it

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
ruff check . && pytest

export LAKE_ACCOUNT_URL=https://<account>.blob.core.windows.net
python -m silver.fetch 2026-11-30 2026-12-07 data/week
python -m silver.run_day data/week/raw data/week/silver --schedule data/week/schedules
python -m gold.run_gold data/week/silver data/week/gold
```

Deploy: `infra/bootstrap.sh`, then `terraform apply` in `infra/data`, `infra/collector`, `infra/databricks` and `infra/unity`, then `func azure functionapp publish <app>` and `databricks bundle deploy`.
