# databricks-medallion

A **Bronze → Silver → Gold** medallion on **Delta Lake** running on **Databricks Free Edition**
(serverless, $0). Builds Unity Catalog tables, then demonstrates `MERGE`, **Time Travel**, `OPTIMIZE`
and a **Spark MLlib** model.

## What it proves
- **Medallion architecture** on Delta: raw (bronze) → cleansed/deduped (silver) → analytics (gold)
- **MERGE** upserts into a current-state table; **Time Travel** (`VERSION AS OF`) recovers history
- **OPTIMIZE ... ZORDER** for layout; Unity Catalog governance (`workspace.portfolio`)
- **Spark MLlib** regression on the gold/silver features
- Runs on **Free Edition serverless** (no cluster to manage, **$0**)

## Environment (verified)
- Workspace: Databricks **Free Edition**, serverless compute
- Serverless execution verified: a cell ran in **11s**, catalogs `samples`, `system`, `workspace`
- Target schema: `workspace.portfolio`

## Tables produced
| Table | Layer | What |
| --- | --- | --- |
| `bronze_events` | Bronze | raw repo events (nulls + duplicates on purpose) |
| `silver_repos` | Silver | deduped to latest per repo, imputed language, `size_mb` |
| `gold_by_language` | Gold | repos / avg_stars / total_mb per language |
| `gold_activity` | Gold | events per month |
| `gold_repo_current` | Gold | upserted current state via `MERGE` |

## Run
Import [`notebook/medallion.py`](notebook/medallion.py) into the Databricks workspace
(Workspace → Import → File) and **Run all**. It prints:
`BRONZE_ROWS`, `SILVER_ROWS`, `TIME_TRAVEL_ before/after/v0`, `HISTORY_VERSIONS`, `ML_RMSE`.

## Evidence (captured live — Free Edition serverless)
Executed via the Databricks SQL Statements API against the **Serverless Starter Warehouse**:

| Check | Result |
| --- | --- |
| Bronze rows | **125** (120 + 5 intentional duplicates) |
| Silver rows | **120** (deduped to latest per repo) |
| MERGE (upsert) | **120** rows |
| Time Travel | before `1577` · `VERSION AS OF 1` = `1577` · current `2577` |
| DESCRIBE HISTORY | **3** versions |
| OPTIMIZE ... ZORDER | **SUCCEEDED** |
| Top languages (gold) | Go 19 · HCL 18 · Java 15 · Rust 14 · Python 12 |

## Architecture
See [`ARCHITECTURE.md`](ARCHITECTURE.md) (Mermaid).
