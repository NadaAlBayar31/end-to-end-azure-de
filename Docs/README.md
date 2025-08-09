# Azure Data Engineering: On‑Prem SQL → ADLS → Delta → Synapse Serverless

![Architecture](pipeline.png)

## Overview
One pipeline: ingest **AdventureWorksLT/SalesLT** from on‑prem SQL Server into **ADLS Gen2 (bronze)**, transform to **Delta (silver/gold)** with **Databricks**, and surface **views** in **Synapse Serverless**. No dedicated SQL pool.

## Services
- **Azure Data Factory** (via Self‑Hosted IR) — copy + orchestration  
- **ADLS Gen2** — bronze / silver / gold zones  
- **Azure Databricks (Spark)** — transform → Delta  
- **Synapse Serverless SQL** — external data source + views  
- **Microsoft Entra ID** & **Key Vault** — access + secrets

## Endpoints
- **Serverless endpoint:** `nada31-ondemand.sql.azuresynapse.net`  
- **Database:** `gold_db`

## Data flow
1. ADF copies `SalesLT.*` → **bronze** as Parquet.  
2. Databricks reads bronze → writes **Delta** to **silver/gold** at `*/SalesLT/<Table>`.  
3. Synapse Serverless exposes **views** over Delta table roots.  
4. Optional pipeline: enumerate folders and call a stored proc to (re)create views.

---

## Synapse setup (HTTPS + SAS) — minimal
> Generate a **container SAS** on `gold` with **Read + List** and paste it below.

```sql
USE gold_db;
CREATE MASTER KEY ENCRYPTION BY PASSWORD = 'Strong_One_For_Metadata!';

-- Paste your SAS token (must start with ?sv= and include List)
BEGIN TRY
  ALTER DATABASE SCOPED CREDENTIAL cred_gold_sas
  WITH IDENTITY='SHARED ACCESS SIGNATURE', SECRET='?sv=...&sp=rl...';
END TRY
BEGIN CATCH
  CREATE DATABASE SCOPED CREDENTIAL cred_gold_sas
  WITH IDENTITY='SHARED ACCESS SIGNATURE', SECRET='?sv=...&sp=rl...';
END CATCH;

BEGIN TRY
  CREATE EXTERNAL DATA SOURCE ds_gold_https
  WITH ( LOCATION='https://nada31.dfs.core.windows.net/gold', CREDENTIAL=cred_gold_sas );
END TRY
BEGIN CATCH
  DROP EXTERNAL DATA SOURCE ds_gold_https;
  CREATE EXTERNAL DATA SOURCE ds_gold_https
  WITH ( LOCATION='https://nada31.dfs.core.windows.net/gold', CREDENTIAL=cred_gold_sas );
END CATCH;
```

**View generator**
```sql
CREATE OR ALTER PROC dbo.create_sql_serverless_view_Goals @viewName NVARCHAR(100) AS
BEGIN
  SET NOCOUNT ON;
  DECLARE @p NVARCHAR(4000) = N'SalesLT/' + LTRIM(RTRIM(@viewName));  -- Delta ROOT
  EXEC(N'CREATE OR ALTER VIEW dbo.' + QUOTENAME(@viewName) + N' AS
        SELECT * FROM OPENROWSET(
          BULK ''' + @p + N''',
          DATA_SOURCE=''ds_gold_https'',
          FORMAT=''DELTA'') AS r;');
END;
```

**Sanity**
```sql
EXEC dbo.create_sql_serverless_view_Goals N'Address';
SELECT TOP 5 * FROM dbo.Address;
```

---

## Databricks minimal transform
```python
raw    = "abfss://bronze@nada31.dfs.core.windows.net/SalesLT"
silver = "abfss://silver@nada31.dfs.core.windows.net/SalesLT"
gold   = "abfss://gold@nada31.dfs.core.windows.net/SalesLT"

t = "Address"
df = spark.read.parquet(f"{raw}/{t}/*.parquet")
# TODO: add cleanup/typing
df.write.mode("overwrite").format("delta").save(f"{silver}/{t}")
df.write.mode("overwrite").format("delta").save(f"{gold}/{t}")  # if promoted
```

---

## Orchestration (ADF/Synapse)
- **Get Metadata** on `gold/SalesLT` → **Child items**
- **ForEach → Stored procedure**  
  - Items: `@activity('GetTableNames').output.childItems`  
  - SP: `[dbo].[create_sql_serverless_view_Goals]`  
  - Param `viewName`: `@item().name`

![Pipeline](pipeline.png)

---

## Security (DB access)
```sql
USE gold_db;
CREATE USER [your_email@domain] FROM EXTERNAL PROVIDER;  -- ok if exists
ALTER ROLE db_datareader ADD MEMBER [your_email@domain];
```

## Runbooks
- **Rotate SAS:** regenerate container SAS (Read + List) →
```sql
ALTER DATABASE SCOPED CREDENTIAL cred_gold_sas
WITH IDENTITY='SHARED ACCESS SIGNATURE', SECRET='?sv=...';
```
- **Refresh one view:**  
```sql
EXEC dbo.create_sql_serverless_view_Goals N'<TableName>';
```
- **Backfill:** re‑copy to bronze → re‑run Databricks → refresh view.

## Troubleshooting
- Listing error on `_delta_log` → SAS missing **List** or expired; update credential.  
- Empty view → path wrong; point to **table root** (no `_delta_log`).  
- Auth error in Desktop/Service → grant your AAD user to `db_datareader` on `gold_db`.
