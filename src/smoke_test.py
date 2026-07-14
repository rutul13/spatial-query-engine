"""
smoke_test.py

Small-scale dry run of the full pipeline (a few files, 3-6M records instead
of 180M+) to confirm everything still works end to end - schema routing,
both join paths, custom partitioning - before committing to the real run in
spatial_engine.py, which takes hours. Runs brute-force first, then the
indexed join, and checks they agree on the same match count.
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

# one file per era is usually enough to land in the 3-6M record range and
# still hit both code paths (GPS route + ID route)
FILES_PER_ERA = 1

def main():
    print("\n--- Pipeline Smoke Test (small-scale dry run) ---")
    spark = get_sedona_spark_session("Pipeline-Smoke-Test")

    print("1. Loading & Transforming Spatial CRS...")
    transform_shapefile_crs(spark, config.SHAPEFILE_PATH)

    print("2. Inspecting Metadata & Routing Files by Schema Era...")
    id_files, gps_files = route_parquet_files(spark, config.PARQUET_GLOB_PATH)
    id_subset = id_files[:FILES_PER_ERA]
    gps_subset = gps_files[:FILES_PER_ERA]
    print(f"   -> Found {len(id_files)} ID-route files total, using {len(id_subset)} for this test")
    print(f"   -> Found {len(gps_files)} GPS-route files total, using {len(gps_subset)} for this test\n")

    spatial_dfs = []
    total_records = 0

    if id_subset:
        print("3A. Processing Tabular ID-Based Data...")
        df_id, count = process_modern_data(spark, id_subset)
        print(f"    -> Ingested {count:,} modern records.")
        spatial_dfs.append(df_id)
        total_records += count

    if gps_subset:
        print("3B. Processing Spatial GPS-Based Data...")
        df_gps, count = process_legacy_data(spark, gps_subset)
        print(f"    -> Ingested {count:,} legacy records.")
        spatial_dfs.append(df_gps)
        total_records += count

    if not spatial_dfs:
        print("No files found to test with. Check config.PARQUET_GLOB_PATH.")
        spark.stop()
        return

    # partitioning already happened inside process_legacy_data (on the raw
    # GPS points), so nothing extra to do here - just unify and join
    unified_df = spatial_dfs[0]
    if len(spatial_dfs) > 1:
        unified_df = unified_df.union(spatial_dfs[1])
    unified_df.createOrReplaceTempView("spatial_taxi")

    print(f"\n4. Total test records: {total_records:,}")

    print("5. Generating Target Spatial Grid...")
    build_target_grid(spark)

    # same config toggling as benchmark_cartesian.py - kept it duplicated
    # here instead of importing a shared helper since this file needs to
    # stay runnable on its own without depending on the benchmark script
    print("\n6. Running brute-force (Cartesian) join first...")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    spark.conf.set("sedona.global.index", "false")
    spark.conf.set("sedona.join.autoBroadcastJoinThreshold", "-1")

    start = time.time()
    cartesian_count = spark.sql("""
        SELECT count(*)
        FROM spatial_taxi t, target_grid g
        WHERE ST_Intersects(t.pickup_polygon, g.target_box)
    """).collect()[0][0]
    cartesian_time = time.time() - start
    print(f"   -> Brute-force: {cartesian_count:,} matches in {cartesian_time:.2f}s")

    print("\n7. Running R-Tree indexed join second...")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10485760")
    spark.conf.set("sedona.global.index", "true")
    spark.conf.set("sedona.global.indextype", "rtree")
    spark.conf.set("sedona.join.autoBroadcastJoinThreshold", "67108864")

    start = time.time()
    indexed_count = spark.sql("""
        SELECT /*+ BROADCAST(g) */ count(*)
        FROM spatial_taxi t JOIN target_grid g
        ON ST_Intersects(t.pickup_polygon, g.target_box)
    """).collect()[0][0]
    indexed_time = time.time() - start
    print(f"   -> Indexed: {indexed_count:,} matches in {indexed_time:.2f}s")

    print("\n--- Smoke Test Result ---")
    if cartesian_count == indexed_count:
        print(f"PASS: Both joins agree on {cartesian_count:,} matches.")
        print("Pipeline looks healthy, should be safe to run the full spatial_engine.py.")
    else:
        print(f"MISMATCH: brute-force found {cartesian_count:,}, indexed found {indexed_count:,}.")
        print("Something's off, don't run the full job yet - go debug this first.")

    spark.stop()

if __name__ == "__main__":
    main()
