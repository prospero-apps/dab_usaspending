import sys

from usaspending.usaspending_utils import get_duration
from pyspark.sql.functions import create_map, lit, col

pipeline_id = sys.argv[1]
run_id = sys.argv[2]
task_id = sys.argv[3]
processed_timestamp = sys.argv[4]
catalog = sys.argv[5]

df = spark.read.table(f"{catalog}.01_bronze.awards")

df = get_duration(spark, df, "startDate", "endDate", "award_duration")

df = df.withColumn(
    "metadata",
    create_map(
        lit("pipeline_id"), lit(pipeline_id),
        lit("run_id"), lit(run_id),
        lit("task_id"), lit(task_id),
        lit("processed_timestamp"), lit(processed_timestamp)
    )
)

df = df.select(
    col("awardId").alias("award_id"),
    col("recipientName").alias("recipient_name"),
    col("AwardingAgency").alias("awarding_agency"),
    col("AwardAmount").alias("award_amount"),
    col("AwardType").alias("award_type"),
    col("naicsDescription").alias("naics_description"),
    col("pscDescription").alias("psc_description"),
    col("placeOfPerformanceState").alias("state_code"),
    col("startDate").alias("start_date"),
    col("endDate").alias("end_date"),
    col("award_duration"),
    col("metadata")
)

df.write.\
    mode("overwrite").\
    option("overwriteSchema", "true").\
    saveAsTable(f"{catalog}.02_silver.awards")