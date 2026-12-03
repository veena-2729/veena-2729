# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Volume schema path fix


from pyspark.sql.functions import (
    col,
    count,
    when,
    trim
)


SOURCE_PATH = "/Volumes/manufacturing/manufucaturing_schema/landing/"


files = [
    "machines.csv",
    "production.csv",
    "quality_inspections.csv",
    "machine_downtime.csv"
]


for file_name in files:


    print("=" * 70)
    print(f"FILE: {file_name}")
    print("=" * 70)


    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(SOURCE_PATH + file_name)
    )


    print("Total Rows:", df.count())
    print("Total Columns:", len(df.columns))


    df.printSchema()


    display(df.limit(5))


    missing_values = df.select([
        count(
            when(
                col(c).isNull() |
                (trim(col(c)) == ""),
                c
            )
        ).alias(c)
        for c in df.columns
    ])


    display(missing_values)


# COMMAND ----------

# DBTITLE 1,Bronze table schema path fix
# MAGIC %sql
# MAGIC SELECT COUNT(*)
# MAGIC FROM manufacturing.manufucaturing_schema.bronze_machines;
# MAGIC
# MAGIC
# MAGIC SELECT COUNT(*)
# MAGIC FROM manufacturing.manufucaturing_schema.bronze_production;
# MAGIC
# MAGIC
# MAGIC SELECT COUNT(*)
# MAGIC FROM manufacturing.manufucaturing_schema.bronze_quality_inspections;
# MAGIC
# MAGIC
# MAGIC SELECT COUNT(*)
# MAGIC FROM manufacturing.manufucaturing_schema.bronze_machine_downtime;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*)
# MAGIC FROM manufacturing.manufucaturing_schema.bronze_machines;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*)
# MAGIC FROM manufacturing.manufucaturing_schema.bronze_production;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*)
# MAGIC FROM manufacturing.manufucaturing_schema.bronze_quality_inspections;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*)
# MAGIC FROM manufacturing.manufucaturing_schema.bronze_machine_downtime;