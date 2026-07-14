"""
benchmark_broadcast.py

One-off script to measure the throughput difference between a plain shuffle
join and a broadcast join on the zone lookup - this is where the "3x
throughput / minimized shuffle" number on my resume/README comes from.

The idea: the zones table is tiny (~260 rows) and the taxi table is huge.
If Spark does a normal shuffle (sort-merge) join it has to hash and shuffle
the ENTIRE big table across the network to line rows up by key. If it
broadcasts the tiny table instead, every worker gets its own copy of zones
and the big table never moves. This script runs the join both ways on the
same data and reports the speedup.

Like benchmark_cartesian.py, this is a measurement script, not something to
run casually - use smoke_test.py for a quick health check instead.
"""

import time
import config
from spark_setup import get_sedona_spark_session
from spatial_modules import transform_shapefile_crs, route_parquet_files


def load_modern_raw(spark, id_files):
    """
    Loads the ID-based (post-2016) files with the same per-file schema-safe
    cast as the real pipeline, but stops BEFORE the join - this benchmark
    needs the raw taxi_id + zones tables separately so it can join them two
    different ways below. Only uses the ID route since that's a clean
    equi-join on PULocationID; the GPS route's ST_Contains can't be done as
    a plain shuffle join anyway.
    """
    df = None
    total = 0
    for file in id_files:
        temp = spark.read.parquet(file)
        total += temp.count()
        clean = temp.selectExpr(
            "cast(passenger_count as int) as passenger_count",
            "cast(trip_distance as double) as trip_distance",
            "cast(PULocationID as bigint) as PULocationID"
        )
        df = clean if df is None else df.union(clean)
    df.createOrReplaceTempView("taxi_id")
    return total


def run_shuffle_join(spark):
    """
    Broadcast turned OFF - forces Spark to shuffle the big taxi table across
    the network to do a sort-merge join. This is the slow baseline.
    """
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")

    start = time.time()
    spark.sql("""
        SELECT count(*)
        FROM taxi_id t
        JOIN zones z ON t.PULocationID = cast(z.LocationID as BIGINT)
        WHERE z.geometry IS NOT NULL
    """).collect()
    return time.time() - start


def run_broadcast_join(spark):
    """
    Broadcast ON via the hint - the tiny zones table gets shipped to every
    worker and the big taxi table stays put. No big-table shuffle.
    """
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10485760")

    start = time.time()
    spark.sql("""
        SELECT /*+ BROADCAST(z) */ count(*)
        FROM taxi_id t
        JOIN zones z ON t.PULocationID = cast(z.LocationID as BIGINT)
        WHERE z.geometry IS NOT NULL
    """).collect()
    return time.time() - start


def main():
    print("\n--- Shuffle Join vs. Broadcast Join Benchmark ---\n")
    spark = get_sedona_spark_session("Broadcast-Benchmark")

    print("1. Loading zones + routing files...")
    transform_shapefile_crs(spark, config.SHAPEFILE_PATH)
    id_files, _ = route_parquet_files(spark, config.PARQUET_GLOB_PATH)

    print("2. Loading modern taxi data...")
    total = load_modern_raw(spark, id_files)
    print(f"   -> {total:,} records loaded\n")

    # run the shuffle version first, then broadcast. running each once -
    # could average a few runs to smooth out noise, but the gap here is big
    # enough that one run tells the story clearly enough
    print("3. Running the join WITHOUT broadcast (forces a network shuffle)...")
    shuffle_time = run_shuffle_join(spark)
    print(f"   -> Shuffle join: {shuffle_time:.2f}s\n")

    print("4. Running the same join WITH broadcast (no big-table shuffle)...")
    broadcast_time = run_broadcast_join(spark)
    print(f"   -> Broadcast join: {broadcast_time:.2f}s\n")

    print("--- Results ---")
    print(f"Shuffle join:   {shuffle_time:.2f}s")
    print(f"Broadcast join: {broadcast_time:.2f}s")
    if broadcast_time > 0:
        speedup = shuffle_time / broadcast_time
        print(f"Broadcast is {speedup:.1f}x faster (throughput gain from skipping the shuffle)")

    spark.stop()


if __name__ == "__main__":
    main()
