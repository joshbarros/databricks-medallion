# Architecture

```mermaid
flowchart LR
    subgraph Ingestion
      A[Repo events<br/>nulls + duplicates]
    end
    A --> B[(bronze_events<br/>Delta)]
    B -->|dedupe latest + impute| S[(silver_repos<br/>Delta)]
    S --> G1[(gold_by_language)]
    S --> G2[(gold_activity)]
    S -->|MERGE upsert| G3[(gold_repo_current)]
    G3 --> TT[[Time Travel<br/>VERSION AS OF]]
    S --> OPT[[OPTIMIZE ... ZORDER]]
    S --> ML[[MLlib LinearRegression<br/>stars ~ size + language]]
```

## Layers
- **Bronze**: append-only raw events; deliberately imperfect (null language, duplicate repo rows).
- **Silver**: `row_number()` over `repo` ordered by `event_ts` keeps the latest; `coalesce` imputes
  `Unknown`; derived `size_mb`.
- **Gold**: `gold_by_language`, `gold_activity`, and `gold_repo_current` maintained by `MERGE`.

## Delta capabilities demonstrated
- **MERGE** (matched update / not-matched insert) for current-state upserts
- **Time Travel**: `SELECT ... FROM gold_repo_current VERSION AS OF 0`
- **OPTIMIZE ... ZORDER BY (language)** for data layout
- **DESCRIBE HISTORY** to inspect table versions

## Runtime
Databricks **Free Edition** serverless compute ($0). Unity Catalog schema `workspace.portfolio`.
