import os
import sys
import pytest

# Run the tests from the root directory
sys.path.append(os.getcwd())

# Return a Spark session fixture for tests, trying Databricks first, then falling back to local Spark.
@pytest.fixture()
def spark():
    try:
        from databricks.connect import DatabricksSession
        spark = DatabricksSession.builder.getOrCreate()
    except ImportError:
        try:
            from pyspark.sql import SparkSession
            spark = SparkSession.builder.getOrCreate()
        except:
            raise ImportError("Neither Databricks nor Spark session is available.")
    return spark
