SELECT DB_NAME() AS db_in_use;  -- must return gold_db
CREATE MASTER KEY ENCRYPTION BY PASSWORD = 'Strong_One_For_Metadata!';
DROP DATABASE SCOPED CREDENTIAL cred_gold_sas;  -- OK if it errors "does not exist"
CREATE DATABASE SCOPED CREDENTIAL cred_gold_sas
WITH IDENTITY = 'SHARED ACCESS SIGNATURE',
     SECRET   = '?sp=racwleo&st=2025-08-09T19:43:49Z&se=2025-08-10T03:58:49Z&spr=https&sv=2024-11-04&sr=c&sig=Yc15h3%2BdLkmXu0s2bP2c1SVfACeuHSxdDDpjg9CUuKI%3D';
DROP EXTERNAL DATA SOURCE ds_gold_https;  -- OK if it errors "does not exist"
CREATE EXTERNAL DATA SOURCE ds_gold_https
WITH (
  LOCATION   = 'https://nada31.dfs.core.windows.net/gold',
  CREDENTIAL = cred_gold_sas
);
CREATE OR ALTER PROC dbo.create_sql_serverless_view_Goals
  @viewName NVARCHAR(100)
AS
BEGIN
  SET NOCOUNT ON;

  DECLARE @name NVARCHAR(100) = LTRIM(RTRIM(@viewName));   -- e.g., Address
  IF @name IS NULL OR @name = '' THROW 50001, 'Empty table name', 1;

  -- Delta table ROOT under SalesLT (NOTE: no trailing slash)
  DECLARE @rel_path NVARCHAR(4000) = N'SalesLT/' + @name;

  DECLARE @sql NVARCHAR(MAX) = N'
    CREATE OR ALTER VIEW dbo.' + QUOTENAME(@name) + N' AS
    SELECT *
    FROM OPENROWSET(
      BULK ''' + @rel_path + N''',
      DATA_SOURCE = ''ds_gold_https'',
      FORMAT = ''DELTA''
    ) AS r;';
  EXEC (@sql);
END
EXEC dbo.create_sql_serverless_view_Goals N'Address';
SELECT TOP 5 * FROM dbo.Address;