import time
import config
from spark_setup import get_sedona_spark_session
from spatial_modules import (
    transform_shapefile_crs, 
    route_parquet_files, 
    process_modern_data, 
    process_legacy_data, 
    build_target_grid
)

def main():
    print("\n--- Booting Modular NYC Taxi Spatial Engine ---")
    spark = get_sedona_spark_session()
    
    print("1. Loading & Transforming Spatial CRS...")
    transform_shapefile_crs(spark, config.SHAPEFILE_PATH)
    
    print("2. Inspecting Metadata & Routing Files by Schema Era...")
    id_files, gps_files = route_parquet_files(spark, config.PARQUET_GLOB_PATH)
    print(f"   -> Found {len(id_files)} files with Zone IDs (Tabular Format)")
    print(f"   -> Found {len(gps_files)} files with GPS Coordinates (Spatial Format)\n")

    spatial_dfs = []

    if id_files:
        print("3A. Processing Tabular ID-Based Data...")
        spatial_id_df, count = process_modern_data(spark, id_files)
        print(f"    -> [VALIDATION] Ingested {count:,} modern records.")
        spatial_dfs.append(spatial_id_df)

    if gps_files:
        print("3B. Processing Spatial GPS-Based Data (Heavy Computation)...")
        spatial_gps_df, count = process_legacy_data(spark, gps_files)
        print(f"    -> [VALIDATION] Ingested {count:,} legacy records.")
        spatial_dfs.append(spatial_gps_df)

    print("\n4. Unifying Geographic Datasets...")
    if not spatial_dfs:
        print("No valid data found. Exiting.")
        spark.stop()
        return

    unified_df = spatial_dfs[0]
    if len(spatial_dfs) > 1:
        unified_df = unified_df.union(spatial_dfs[1])
        
    # note: custom spatial partitioning happens INSIDE process_legacy_data now,
    # on the raw GPS points before they collapse to centroids - that's where it
    # actually helps. doing it here on the unified centroid data was the old
    # (weaker) approach, since post-centroid every zone is a single point.
    unified_df.createOrReplaceTempView("spatial_taxi")

    print("5. Generating Target Spatial Grid...")
    build_target_grid(spark)

    print("\n[Execution] Commencing Unified Indexed Spatial Join...")
    start_time = time.time()
    
    total_matches = spark.sql("""
        SELECT /*+ BROADCAST(g) */ count(*)
        FROM spatial_taxi t JOIN target_grid g
        ON ST_Intersects(t.pickup_polygon, g.target_box)
    """).collect()[0][0]
    
    elapsed = time.time() - start_time
    print(f"\nSUCCESS: Modular engine safely processed dataset in {elapsed//60:.0f} minutes and {elapsed%60:.2f} seconds.")
    print(f"Total unique matching records found inside target grid: {total_matches:,}")
    
    spark.stop()

if __name__ == "__main__":
    main()