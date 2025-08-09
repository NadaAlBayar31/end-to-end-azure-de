# Architecture

![Diagram](pipeline.png)

## Overview
On‑prem **AdventureWorksLT / SalesLT** tables are ingested to **ADLS Gen2** (bronze), transformed with **Databricks** to **Delta Lake** (silver/gold), and queried by **Synapse Serverless SQL** using views over Delta table roots. No dedicated SQL pool.

## Components & responsibilities
- **Azure Data Factory (ADF)** — copy from on‑prem via Self‑Hosted IR; orchestration (Get Metadata → ForEach → Stored Proc).
- **Azure Data Lake Storage Gen2 (nada31)** — data zones: **bronze**, **silver**, **gold**.
- **Azure Databricks (Spark)** — read bronze Parquet; clean/typify; write **Delta** to silver/gold.
- **Synapse Serverless SQL (workspace: nada31, DB: gold_db)** — exposes **views** over Delta using `OPENROWSET`.
- **Azure Key Vault** — store secrets (e.g., SAS token).
- **Microsoft Entra ID** — database access for users.

## Data flow
1. **Ingest**: ADF copies `SalesLT.*` → `bronze/SalesLT/<Table>/` as Parquet.
2. **Transform**: Databricks reads bronze, writes **Delta** to `silver/SalesLT/<Table>/` (optionally promote to `gold/SalesLT/<Table>/`).
3. **Expose**: Synapse Serverless creates **views** over the **Delta table roots** under `gold/SalesLT/<Table>`.
4. **Orchestrate**: ADF pipeline enumerates folders and calls the stored proc per table.

## Storage layout
```
adls: nada31
└── bronze/
    └── SalesLT/<Table>/Address.parquet …
└── silver/
    └── SalesLT/<Table>/_delta_log/ …
└── gold/
    └── SalesLT/<Table>/_delta_log/ …
```

## Synapse details
- **Endpoint**: `nada31-ondemand.sql.azuresynapse.net`
- **Database**: `gold_db`
- **External data source**: HTTPS + **container SAS** (Read + List) to `https://nada31.dfs.core.windows.net/gold`
- **View generator proc**: `dbo.create_sql_serverless_view_Goals(@viewName)` → creates `dbo.<Table>` over `OPENROWSET(BULK 'SalesLT/<Table>', DATA_SOURCE='ds_gold_https', FORMAT='DELTA')`

## Identities & access
- **User access to DB**:
  ```sql
  USE gold_db;
  CREATE USER [user@domain] FROM EXTERNAL PROVIDER;  -- ok if exists
  ALTER ROLE db_datareader ADD MEMBER [user@domain];
  ```
- **Synapse → ADLS (HTTPS route)**: DB scoped credential with **SAS (Read + List)**; rotate per policy and `ALTER` the credential secret.

## Run sequence (operator)
1. Ingest (ADF Copy) → bronze.
2. Transform (Databricks) → silver/gold (Delta).
3. In Synapse: ensure credential + external data source exist.
4. Run stored proc per table (manually or via pipeline) to (re)build views.
5. Query views in `gold_db`.

## Monitoring
- **ADF**: pipeline runs (copy + SP iterations).
- **Databricks**: job run history; auto‑terminate clusters.
- **Synapse**: keep queries selective (serverless pay‑per‑scan).

## Troubleshooting pointers
- **OPENROWSET cannot list `_delta_log`** → SAS missing **List** or expired; update the credential.
- **Zero rows** → path points to a file or `_delta_log`; point to the **Delta table root**.
- **Auth errors** → AAD user not in `db_datareader` on `gold_db`.

## Key decisions
- Use **Serverless** over Dedicated SQL Pool to minimize cost/ops.
- Use **Delta Lake** for reliability and ACID in lake zones.
- Prefer **HTTPS + SAS** for course parity; ABFSS + Managed Identity can replace SAS later.
