# Phase 0 Spec: Foundation

## Goal
Stand up the Azure foundation for the MTA real-time pipeline entirely from code, so the environment can be destroyed and rebuilt at any time.

## Resources
| Resource | Purpose |
|---|---|
| Resource group | Container for everything in the dev environment |
| Remote state storage (bootstrap script) | Terraform state with Entra ID auth, separate from app resources |
| ADLS Gen2 storage account | Data lake with bronze, silver and gold containers |
| Event Hubs namespace + event hub | Streaming ingest via the Kafka-compatible endpoint (Standard tier) |
| Databricks workspace | Spark and Structured Streaming processing in Phase 2 |
| Role assignment | Lets the signed-in user publish to Event Hubs without shared keys |

## Decisions
- Entra ID auth instead of shared keys wherever possible.
- One environment (dev) for now. The environment name is a variable if a second one is ever needed.
- State storage is created by script, not Terraform, to avoid the chicken-and-egg problem.
- Databricks uses the premium SKU, which also keeps access control features available later.

## Out of scope for Phase 0
Access connector between Databricks and the lake, Unity Catalog, clusters, jobs, the poller, Data Factory, Purview.

## Cost controls
- Budget alert created in the portal before any apply.
- Event Hubs Standard is billed while it exists, so destroy when not working.
- Databricks has no compute cost until clusters or jobs run.

## Acceptance criteria
- [ ] terraform apply builds everything from a clean state
- [ ] terraform destroy removes everything except the state storage
- [ ] CI is green on every push (fmt, validate, ruff, pytest)
- [ ] Outputs show the storage account, event hub and Databricks URL
