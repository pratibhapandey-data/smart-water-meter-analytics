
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
    ("M001", "2026-10-01 09:00:00", 132.0, "ACTIVE"),
    ("M002", "2026-10-01 10:00:00", 80.0, "ACTIVE"),
    ("M003", "2026-10-01 11:00:00", 95.0, "ACTIVE"),
    ("M003", "2026-10-01 11:00:00", 95.0, "ACTIVE")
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
# Remove identical full-row duplicates
distinct_source_df = source_df.dropDuplicates([
    "meter_id",
    "reading_time",
    "consumption_litres",
    "status"
])

# Count distinct payloads for each business key
key_summary_df = (
    distinct_source_df
    .groupBy("meter_id", "reading_time")
    .count()
)

# Identify conflicting business keys
conflicting_keys_df = (
    key_summary_df
    .filter(col("count") > 1)
    .select("meter_id", "reading_time")
)

# Quarantine all records belonging to conflicting keys
quarantine_df = source_df.join(
    conflicting_keys_df,
    on=["meter_id", "reading_time"],
    how="left_semi"
)

# Exclude conflicting keys from the merge source
merge_candidates_df = source_df.join(
    conflicting_keys_df,
    on=["meter_id", "reading_time"],
    how="left_anti"
)

# Collapse identical records safely
merge_source_df = merge_candidates_df.dropDuplicates([
    "meter_id",
    "reading_time"
])

# Display results
quarantine_df.show(truncate=False)
merge_source_df.show(truncate=False)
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
