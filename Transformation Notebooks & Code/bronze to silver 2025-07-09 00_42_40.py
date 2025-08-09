# Databricks notebook source
tables = [
    "Address", "Customer", "CustomerAddress", "Product",
    "ProductCategory", "ProductDescription", "ProductModel",
    "ProductModelProductDescription", "SalesOrderDetail", "SalesOrderHeader"
]

for table in tables:
    bronze_path = f"wasbs://bronze@nada31.blob.core.windows.net/SalesLT/{table}/{table}.parquet"
    print(f"Reading {bronze_path}")
    df = spark.read.parquet(bronze_path)
    # Optionally: do your transformation here


# COMMAND ----------

# MAGIC %md
# MAGIC Start code Block The H solution

# COMMAND ----------

acct_key = dbutils.secrets.get(
    scope="myStorageSpace", 
    key="storage-account-key"
)

spark.conf.set(
    "fs.azure.account.key.nada31.blob.core.windows.net",
    acct_key
)

# COMMAND ----------

# MAGIC %md
# MAGIC Mounting data using wasbs

# COMMAND ----------

dbutils.fs.ls("wasbs://bronze@nada31.blob.core.windows.net/SalesLT/")

# COMMAND ----------

dbutils.fs.ls("wasbs://silver@nada31.blob.core.windows.net/")

# COMMAND ----------

input_path = "wasbs://bronze@nada31.blob.core.windows.net/SalesLT/"
output_path = "wasbs://silver@nada31.blob.core.windows.net/"
spark.conf.set("spark.sql.shuffle.partitions", "4")

# COMMAND ----------

# MAGIC %md
# MAGIC Transform Address Table

# COMMAND ----------

df = spark.read.parquet("wasbs://bronze@nada31.blob.core.windows.net/SalesLT/Address/Address.parquet")
df.write.mode('overwrite').parquet("wasbs://silver@nada31.blob.core.windows.net/SalesLT/Address/")


# COMMAND ----------

display(df)

# COMMAND ----------

from pyspark.sql.functions import date_format
from pyspark.sql.types import TimestampType

df = df.withColumn(
    "ModifiedDate",
    date_format(df["ModifiedDate"].cast(TimestampType()), "yyyy-MM-dd")
)


# COMMAND ----------

display(df)

# COMMAND ----------

# MAGIC %md
# MAGIC Doing transformation for all the tables

# COMMAND ----------

table_names = []
for i in dbutils.fs.ls("wasbs://bronze@nada31.blob.core.windows.net/SalesLT/"):
   
    table_names.append(i.name.split('/')[0])

print(table_names)


# COMMAND ----------


from pyspark.sql.functions import from_utc_timestamp, date_format
from pyspark.sql.types import TimestampType

for table_name in table_names:
    bronze_path = f"wasbs://bronze@nada31.blob.core.windows.net/SalesLT/{table_name}/{table_name}.parquet"
    silver_path = f"wasbs://silver@nada31.blob.core.windows.net/SalesLT/{table_name}"

    print(f"Processing table: {table_name}")
    df = spark.read.format("parquet").load(bronze_path)
    
    # Example transformation: Format all columns containing 'Date'
    for col in df.columns:
        if 'Date' in col:
            df = df.withColumn(
                col, 
                date_format(from_utc_timestamp(df[col].cast(TimestampType()), "UTC"), "yyyy-MM-dd")
            )
    
    df.write.format("delta").mode("overwrite").save(silver_path)
    print(f"Saved {table_name} to Silver.")



# COMMAND ----------

display(df)