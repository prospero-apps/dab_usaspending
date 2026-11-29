from pyspark.sql.functions import col, unix_timestamp
from pyspark.sql.types import IntegerType

def get_duration(spark, df,start_col, end_col, output_col):
    """
    Calculate the duration between two timestamp columns in a DataFrame.

    Parameters:
    spark (SparkSession): The Spark session.
    df (DataFrame): The input DataFrame containing the timestamp columns.
    start_col (str): The name of the start timestamp column.
    end_col (str): The name of the end timestamp column.
    output_col (str): The name of the output column to store the duration.

    Returns:
    DataFrame: A new DataFrame with an additional column for the duration in days.
    """
    return df.withColumn(
        output_col, 
        ((unix_timestamp(col(end_col)) - unix_timestamp(col(start_col))) / (24 * 60 * 60)).cast(IntegerType())
    )