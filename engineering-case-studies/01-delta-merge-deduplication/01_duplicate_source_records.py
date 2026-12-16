
# Databricks notebook source
# Scenario 01: Duplicate source records in Delta MERGE

from delta.tables import DeltaTable

from pyspark.sql.functions import col, to_timestamp
from pyspark.sql import Window
from pyspark.sql.functions import count, col

# 1. Create an initial target table
target_data = [
    ("M001", "2026-10-01 09:00:00", 125.5, "ACTIVE")
]

columns = [
    "meter_id",
    "reading_time",
    "consumption_litres",
    "status"
]

target_df = spark.createDataFrame(target_data, columns)

target_df = target_df.withColumn(
    "reading_time",
    to_timestamp("reading_time")
)

target_table = "water_meter_merge_duplicate_demo"

(
    target_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(target_table)
)

# 2. Create source data with duplicate business keys
source_data = [
    ("M001", "2026-10-01 09:00:00", 130.0, "ACTIVE"),
    ("M001", "2026-10-01 09:00:00", 132.0, "ACTIVE")
]

source_df = spark.createDataFrame(source_data, columns)

source_df = source_df.withColumn(
    "reading_time",
    to_timestamp("reading_time")
)

# Detect duplicate business keys

key_window = Window.partitionBy(
    "meter_id",
    "reading_time"
)

checked_df = source_df.withColumn(
    "key_count",
    count("*").over(key_window)
)

duplicate_records = checked_df.filter(
    col("key_count") > 1
)

unique_records = checked_df.filter(
    col("key_count") == 1
)

duplicate_records.show(truncate=False)
unique_records.show(truncate=False)

# 3. Inspect source duplicates
source_df.groupBy(
    "meter_id", "reading_time"
  
).count().filter(
    col("count") > 1
).show()

# 4. Attempt MERGE - expected to fail because
# two source rows match the same existing target row
delta_target = DeltaTable.forName(spark, target_table)

(
    delta_target.alias("t")
    .merge(
        source_df.alias("s"),
        """
        t.meter_id = s.meter_id
        AND t.reading_time = s.reading_time
        """
    )
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)
