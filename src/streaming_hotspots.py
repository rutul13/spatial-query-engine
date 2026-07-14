import config
from spark_setup import get_sedona_spark_session
from spatial_modules import transform_shapefile_crs
from pyspark.sql.functions import col, window, rand, count

def build_neighbor_weights(spark):
    """
    Precomputes the spatial weights Getis-Ord Gi* needs: which zones
    actually border each other. Two zones count as neighbors if their
    polygons touch (ST_Touches), and every zone also counts as its own
    neighbor - that's what makes this Gi* and not the "excludes itself"
    version, Gi. Only needs to run once at startup since zone geometry
    doesn't change between batches.
    """
    spark.sql("""
        SELECT a.LocationID as zone_id, b.LocationID as neighbor_id
        FROM zones a JOIN zones b ON ST_Touches(a.geometry, b.geometry)
        UNION ALL
        SELECT LocationID as zone_id, LocationID as neighbor_id FROM zones
    """).createOrReplaceTempView("neighbors")

    spark.sql("""
        SELECT zone_id, count(*) as neighbor_count
        FROM neighbors GROUP BY zone_id
    """).createOrReplaceTempView("zone_weights")

def process_batch(df, epoch_id):
    """
    Runs on every micro-batch (10-second trigger). Computes Getis-Ord Gi* per zone:
    is this zone AND its neighbors busier than expected if pickups were
    spread evenly across the city? That's the part a plain Z-score misses -
    it only looks at a zone by itself and ignores whether its neighbors are
    busy too.
    """
    df.createOrReplaceTempView("batch_data")
    spark = df.sparkSession

    # mean_vol/std_vol/n_zones only cover zones that got >=1 pickup this
    # window (groupBy silently drops zero-count zones). At 50k rows/sec
    # across 262 zones that's basically never an issue, but it's not
    # literally always "all 263 zones" - worth remembering if a number
    # ever looks slightly off
    results = spark.sql("""
        WITH stats AS (
            SELECT avg(zone_volume) as mean_vol, stddev(zone_volume) as std_vol, count(*) as n_zones
            FROM batch_data
        ),
        neighborhood_sums AS (
            -- self + real neighbors' pickup volume, per zone
            SELECT n.zone_id as taxi_zone_id, sum(b.zone_volume) as neighborhood_sum
            FROM neighbors n
            JOIN batch_data b ON b.PULocationID = n.neighbor_id
            GROUP BY n.zone_id
        )
        SELECT
            b.window.start as time_window,
            ns.taxi_zone_id,
            b.zone_volume as raw_pickups,
            ns.neighborhood_sum,
            -- standard Gi* formula: (local weighted sum - expected) / expected std dev
            ROUND(
                (ns.neighborhood_sum - s.mean_vol * zw.neighbor_count) /
                (s.std_vol * SQRT((s.n_zones * zw.neighbor_count - POW(zw.neighbor_count, 2)) / (s.n_zones - 1))),
            2) as g_star_zscore,
            CASE WHEN
                (ns.neighborhood_sum - s.mean_vol * zw.neighbor_count) /
                (s.std_vol * SQRT((s.n_zones * zw.neighbor_count - POW(zw.neighbor_count, 2)) / (s.n_zones - 1)))
                > 2.5 THEN 'HOT-SPOT 🔥' ELSE 'Normal' END as status
        FROM neighborhood_sums ns
        JOIN batch_data b ON b.PULocationID = ns.taxi_zone_id
        JOIN zone_weights zw ON zw.zone_id = ns.taxi_zone_id
        CROSS JOIN stats s
        WHERE s.std_vol > 0
        ORDER BY g_star_zscore DESC
        LIMIT 10
    """)

    print(f"\n=== Real-Time Hot-Spot Analysis (Micro-Batch {epoch_id}) ===")
    results.show(truncate=False)

def main():
    print("\n--- Booting Phase 3: High-Throughput Streaming & Getis-Ord G* ---")

    spark = get_sedona_spark_session("Taxi-Streaming-Hotspots")
    spark.conf.set("spark.sql.shuffle.partitions", "4")  # small on purpose, this is a lightweight streaming job, not the full batch pipeline

    print("1. Loading real taxi zone geometry & building the neighbor weights table...")
    transform_shapefile_crs(spark, config.SHAPEFILE_PATH)
    build_neighbor_weights(spark)

    print("2. Initializing 50,000 records/sec Ingestion Simulator...")
    # Spark's built-in "rate" source generates incrementing rows at a fixed
    # rate - stands in for a real Kafka/Kinesis firehose I don't have
    stream_df = spark.readStream \
        .format("rate") \
        .option("rowsPerSecond", 50000) \
        .load()

    # random zone per event, not realistic traffic patterns - just enough
    # randomness that some zones spike and hotspot detection has something
    # to actually find
    taxi_stream = stream_df.withColumn("PULocationID", (rand() * 262 + 1).cast("int")) \
        .withColumn("pickup_time", col("timestamp"))

    print("3. Constructing Tumbling Windows & Aggregating Volume...")
    zone_counts = taxi_stream \
        .withWatermark("pickup_time", "5 seconds") \
        .groupBy(window("pickup_time", "5 seconds"), "PULocationID") \
        .agg(count("*").alias("zone_volume"))

    print("4. Executing Stream Engine... (Press Ctrl+C to terminate)\n")

    # every micro-batch gets routed through process_batch() for the Gi* calc
    query = zone_counts.writeStream \
        .outputMode("update") \
        .foreachBatch(process_batch) \
        .trigger(processingTime="10 seconds") \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    main()
