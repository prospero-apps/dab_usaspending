from src.usaspending.usaspending_utils import get_duration

def test_get_duration(spark):
    # Sample data for testing
    data = [
        ("2023-01-01 00:00:00", "2023-01-02 00:00:00"),
        ("2023-01-01 00:00:00", "2023-01-03 00:00:00"),
        ("2023-01-01 00:00:00", "2023-01-06 00:00:00"),
    ]
    columns = ["start_time", "end_time"]

    # Create a DataFrame from the sample data
    df = spark.createDataFrame(data, columns)

    # Call the get_duration function
    result_df = get_duration(spark, df, "start_time", "end_time", "duration_days")

    # Collect the results
    results = result_df.collect()

    # Expected durations in days
    expected_durations = [1, 2, 5]

    # Assert that the calculated durations match the expected values
    for row, expected in zip(results, expected_durations):
        assert row["duration_days"] == expected
