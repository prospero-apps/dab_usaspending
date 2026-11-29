from pyspark.sql.types import StructType, StructField, StringType, DecimalType, DateType, TimestampType
from pyspark.sql.functions import create_map, lit
import sys
from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()

pipeline_id = sys.argv[1]
run_id = sys.argv[2]
task_id = sys.argv[3]
processed_timestamp = sys.argv[4]
catalog = sys.argv[5]

schema = StructType([
    StructField("awardId", StringType(), True),
    StructField("recipientName", StringType(), True),
    StructField("recipientUei", StringType(), True),
    StructField("awardingAgency", StringType(), True),
    StructField("awardingSubAgency", StringType(), True),
    StructField("awardAmount", DecimalType(), True),
    StructField("totalOutlays", DecimalType(), True),
    StructField("awardType", StringType(), True),
    StructField("naicsCode", StringType(), True),
    StructField("naicsDescription", StringType(), True),
    StructField("pscCode", StringType(), True),
    StructField("pscDescription", StringType(), True),
    StructField("placeOfPerformanceState", StringType(), True),
    StructField("placeOfPerformanceCountry", StringType(), True),
    StructField("startDate", DateType(), True),
    StructField("endDate", DateType(), True),
    StructField("description", StringType(), True),
    StructField("usaSpendingUrl", StringType(), True),
    StructField("scrapedAt", TimestampType (), True),
])

df = spark.read.csv(f"/Volumes/{catalog}/00_landing/source_usaspending_data/awards.csv", header=True, schema=schema)

df = df.withColumn(
    "metadata",
    create_map(
        lit("pipeline_id"), lit(pipeline_id),
        lit("run_id"), lit(run_id),
        lit("task_id"), lit(task_id),
        lit("processed_timestamp"), lit(processed_timestamp)
    )
)

df.write.\
    mode("overwrite").\
    option("overwriteSchema", "true").\
    saveAsTable(f"{catalog}.01_bronze.awards")