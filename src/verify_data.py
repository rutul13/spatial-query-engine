from pyspark.sql import SparkSession

def main():
    print("\n--- Initializing Distributed Spark Session ---")

    # connects directly to the Spark Master node
    spark = SparkSession.builder \
        .appName("Taxi-Data-Verification") \
        .master("spark://spark-master:7077") \
        .getOrCreate()

    print("Spark Session Active! Distributing task to workers...")

    # path as it appears INSIDE the Docker container, not on the host
    data_path = "/opt/bitnami/spark/data/sample/yellow_tripdata_2024-01.parquet"
    df = spark.read.parquet(data_path)

    # .count() is what actually forces Spark to execute - everything above
    # this is lazy and doesn't touch the cluster until an action runs
    total_rows = df.count()

    print("\n" + "="*50)
    print(f"SUCCESS! The cluster processed {total_rows:,} records.")
    print("="*50 + "\n")

    print("Schema check:")
    df.printSchema()

    spark.stop()

if __name__ == "__main__":
    main()
