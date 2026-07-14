"""
benchmark_cartesian.py

One-off script to measure how much the R-Tree indexed join actually saves
over a plain brute-force (Cartesian) spatial join - this is what the "90%
latency reduction" number on my resume/README is based on.

Running the true brute-force version over the whole ~180M record dataset
takes a long time, so this prints a rough ESTIMATE first (based on a small
sample), then actually runs the full brute-force join for real so I can see
how close the estimate got. The full run can take a while - that's expected.

Not meant to be run casually by anyone poking around this repo - use
smoke_test.py instead to just confirm the pipeline works.
"""

import time
import config
from spark_setup import get_sedona_spark_session
from spatial_modules import (
    transform_shapefile_crs,
    route_parquet_files,
    process_modern_data,
    process_legacy_data,
    build_target_grid,
)

# tried a 5% sample first but that alone took ~40 min on this data, dropped
# it to 2% and the estimate was still close enough to be useful
SAMPLE_FRACTION = 0.02


def run_cartesian_join(spark, view_name):
    """Forces a true brute-force join by turning off every Spark/Sedona optimization that would otherwise kick in."""
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    spark.conf.set("sedona.global.index", "false")
    spark.conf.set("sedona.join.autoBroadcastJoinThreshold", "-1")

    start_time = time.time()
    spark.sql(f"""
        SELECT count(*)
        FROM {view_name} t, target_grid g
        WHERE ST_Intersects(t.pickup_polygon, g.target_box)
    """).collect()
    return time.time() - start_time


def run_indexed_join(spark, view_name):
    """Same R-Tree indexed broadcast join spatial_engine.py uses in production."""
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10485760")  # back to Spark's own default
    spark.conf.set("sedona.global.index", "true")
    spark.conf.set("sedona.global.indextype", "rtree")
    spark.conf.set("sedona.join.autoBroadcastJoinThreshold", "67108864")

    start_time = time.time()
    spark.sql(f"""
        SELECT /*+ BROADCAST(g) */ count(*)
        FROM {view_name} t JOIN target_grid g
        ON ST_Intersects(t.pickup_polygon, g.target_box)
    """).collect()
    return time.time() - start_time


def main():
    print("\n--- Cartesian vs. R-Tree Indexed Join Benchmark ---\n")
    spark = get_sedona_spark_session("Cartesian-Benchmark")

    print("1. Loading zones and routing parquet files by schema era...")
    transform_shapefile_crs(spark, config.SHAPEFILE_PATH)
    id_files, gps_files = route_parquet_files(spark, config.PARQUET_GLOB_PATH)
    build_target_grid(spark)

    print("2. Loading the full dataset (same data the real engine uses)...")
    spatial_dfs = []
    total_records = 0

    if id_files:
        df_id, count = process_modern_data(spark, id_files)
        spatial_dfs.append(df_id)
        total_records += count

    if gps_files:
        df_gps, count = process_legacy_data(spark, gps_files)
        spatial_dfs.append(df_gps)
        total_records += count

    unified_df = spatial_dfs[0]
    if len(spatial_dfs) > 1:
        unified_df = unified_df.union(spatial_dfs[1])

    print(f"   -> Total records loaded: {total_records:,}\n")

    # --- STEP 1: quick estimate from a small sample ---
    print(f"3. Running a quick {SAMPLE_FRACTION * 100:.0f}% sample to estimate brute-force runtime...")
    # cache the sample so the join below measures the join, not a full
    # re-read of every input file (without .cache() the lazy sample re-runs
    # the entire upstream pipeline every read - that's what made an early
    # version of this take proportionally longer on 2% than on the full 100%).
    #
    # heads up: this estimate is only a rough "minutes or hours?" gauge, not
    # a precise projection. the sample is small enough to live entirely in
    # RAM, but the full 190M+ set is too big for the workers' cache and spills
    # to disk - so the full run costs more per record than the sample does,
    # and this estimate will tend to UNDER-shoot the real number. that's fine,
    # it's just a sanity check before the real measured run in step 4.
    sample_df = unified_df.sample(fraction=SAMPLE_FRACTION, seed=42).cache()
    sample_df.createOrReplaceTempView("spatial_taxi_sample")
    sample_count = sample_df.count()  # materializes the cache

    sample_time = run_cartesian_join(spark, "spatial_taxi_sample")
    estimated_full_time = (sample_time / sample_count) * total_records

    print(f"   -> Sample: {sample_count:,} records processed in {sample_time:.2f}s")
    print(f"   -> Rough estimate for all {total_records:,} records: "
          f"~{estimated_full_time / 60:.1f} minutes\n")

    # --- STEP 2: the real thing ---
    print("4. Now running the ACTUAL brute-force join on the full dataset.")
    print("   This is the real measured number, not an estimate. Might take a while...\n")
    # deliberately NOT caching the full set here. it's too big to fit in the
    # workers' cache memory so it'd spill to disk anyway, and caching it warm
    # before the indexed join would give that join an unfair head start -
    # making the brute-force-vs-indexed comparison cold-vs-warm instead of
    # apples-to-apples. leaving both joins to pay the same read cost.
    unified_df.createOrReplaceTempView("spatial_taxi_full")

    real_cartesian_time = run_cartesian_join(spark, "spatial_taxi_full")
    print(f"   -> Actual brute-force time: {real_cartesian_time / 60:.1f} minutes "
          f"(estimate was ~{estimated_full_time / 60:.1f} minutes)\n")

    print("5. Running the indexed join on the same full dataset for a fair comparison...")
    real_indexed_time = run_indexed_join(spark, "spatial_taxi_full")
    print(f"   -> Indexed join time: {real_indexed_time / 60:.1f} minutes\n")

    improvement = (real_cartesian_time - real_indexed_time) / real_cartesian_time * 100
    print("--- Results ---")
    print(f"Brute-force (Cartesian) join: {real_cartesian_time / 60:.1f} minutes")
    print(f"R-Tree indexed join:          {real_indexed_time / 60:.1f} minutes")
    print(f"Latency reduced by {improvement:.1f}%")

    spark.stop()


if __name__ == "__main__":
    main()