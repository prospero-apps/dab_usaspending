from pyspark.sql.functions import max, avg, count, round
import sys

catalog = sys.argv[1]

df = spark.read.table(f"{catalog}.02_silver.awards")

df = df.groupBy("recipient_name").agg(
    max("award_duration").alias("max_award_duration"),
    round(max("award_amount"), 2).alias("max_award_amount"),
    round(avg("award_amount"), 2).alias("avg_award_amount"),
    count("award_id").alias("total_awards")
)

df.write.\
    mode("overwrite").\
    option("overwriteSchema", "true").\
    saveAsTable(f"{catalog}.03_gold.recipient_summary")