import glob
import config
from pyspark.sql.utils import AnalysisException

def transform_shapefile_crs(spark, shapefile_path):
    """Loads NYC Taxi Zones and reprojects them from EPSG:2263 (NY State Plane, feet) to EPSG:4326 (lat/lon)."""
    raw_zones = spark.read.format("shapefile").load(shapefile_path)
    raw_zones.createOrReplaceTempView("raw_zones")

    # the shapefile ships in State Plane coords, but everything else here
    # (GPS pickups, target_grid) is plain lat/lon - has to happen before
    # "zones" gets used by anything else
    spark.sql("""
        SELECT 
            LocationID, 
            ST_Transform(geometry, 'epsg:2263', 'epsg:4326') as geometry 
        FROM raw_zones
    """).createOrReplaceTempView("zones")

def route_parquet_files(spark, glob_path):
    """Scans Parquet metadata to separate Tabular ID-Based Data and Spatial GPS-Based Data files."""
    id_files, gps_files = [], []
    for file in glob.glob(glob_path):
        try:
            cols = spark.read.parquet(file).columns
            if "PULocationID" in cols:
                id_files.append(file)
            elif "pickup_longitude" in cols:
                gps_files.append(file)
            else:
                print(f"   [Skipping] {file.split('/')[-1]} has unrecognized schema.")
        except Exception as e:
            print(f"   [Error] Could not read metadata for {file.split('/')[-1]}. It may be corrupted.")
    return id_files, gps_files

def process_modern_data(spark, id_files):
    """Executes tabular ID joins and spatial centroid generation for Tabular ID-Based Data."""
    df_id = None
    record_count = 0

    # reading + casting file-by-file on purpose here instead of
    # spark.read.parquet(*id_files). NYC TLC quietly changed PULocationID
    # from BIGINT to INT32 partway through 2024, and reading everything in
    # one call throws a ClassCastException when Spark tries to merge the
    # schemas. casting per file first avoids that. costs an extra .count()
    # per file instead of one at the end, but that's a fair trade for not
    # having the job die halfway through 170M rows.
    for file in id_files:
        temp_df = spark.read.parquet(file)
        record_count += temp_df.count()

        clean_df = temp_df.selectExpr(
            "cast(passenger_count as int) as passenger_count",
            "cast(trip_distance as double) as trip_distance",
            "cast(PULocationID as bigint) as PULocationID"
        )

        if df_id is None:
            df_id = clean_df
        else:
            df_id = df_id.union(clean_df)

    df_id.createOrReplaceTempView("taxi_id")

    # zones is tiny (263 rows) - force the broadcast instead of hoping
    # Spark's planner picks it on its own
    spatial_df = spark.sql("""
        SELECT /*+ BROADCAST(z) */
            t.passenger_count,
            t.trip_distance,
            ST_Centroid(z.geometry) as pickup_polygon
        FROM taxi_id t
        JOIN zones z ON t.PULocationID = cast(z.LocationID as BIGINT)
        WHERE z.geometry IS NOT NULL
    """)
    return spatial_df, record_count

def process_legacy_data(spark, gps_files):
    """Executes complex ST_Contains spatial point-in-polygon joins for Spatial GPS-Based Data."""
    df_gps = None
    record_count = 0

    # same per-file loop as process_modern_data, same reason (schema drift
    # protection - see the comment up there). could probably be pulled into
    # one shared helper instead of copy-pasted between the two functions,
    # haven't gotten around to it
    for file in gps_files:
        temp_df = spark.read.parquet(file)
        record_count += temp_df.count()

        clean_df = temp_df.selectExpr(
            "cast(passenger_count as int) as passenger_count",
            "cast(trip_distance as double) as trip_distance",
            "cast(pickup_longitude as double) as pickup_longitude",
            "cast(pickup_latitude as double) as pickup_latitude"
        )

        if df_gps is None:
            df_gps = clean_df
        else:
            df_gps = df_gps.union(clean_df)

    # partition on the raw pickup coords BEFORE the join, while the points
    # still have real spatial spread - this is the step that actually speeds
    # up the ST_Contains below. filter out the null/zero junk coords first so
    # they don't all pile into the same grid cell and skew a partition.
    df_gps = df_gps.filter("pickup_longitude IS NOT NULL AND pickup_longitude != 0")
    df_gps = apply_custom_partitioning(df_gps, "pickup_longitude", "pickup_latitude")
    df_gps.createOrReplaceTempView("taxi_gps")

    # pre-2016 data only has raw lat/long, no zone ID, so this needs an
    # actual point-in-polygon check instead of a plain equality join - way
    # more expensive per row, this is the route that actually benefits from
    # the R-Tree index (and from the spatial partitioning just above)
    spatial_df = spark.sql("""
        SELECT /*+ BROADCAST(z) */
            t.passenger_count,
            t.trip_distance,
            ST_Centroid(z.geometry) as pickup_polygon
        FROM taxi_gps t
        JOIN zones z ON ST_Contains(z.geometry, ST_Point(cast(t.pickup_longitude as Decimal(24,20)), cast(t.pickup_latitude as Decimal(24,20))))
        WHERE t.pickup_longitude IS NOT NULL AND t.pickup_longitude != 0
        AND z.geometry IS NOT NULL
    """)
    # (the longitude filter is technically redundant now that the raw points
    # get pre-filtered above, but leaving it - it's cheap and keeps this query
    # correct even if it's ever run on an unfiltered view later)
    return spatial_df, record_count

def apply_custom_partitioning(df, lon_col, lat_col, cell_size=0.01, num_partitions=None):
    """
    Buckets each record into a coarse lat/long grid cell and repartitions on
    that cell, so records that are physically near each other land on the
    same worker instead of getting scattered by Spark's default hash
    partitioning. This is what makes the point-in-polygon join cheaper - a
    worker holding one grid cell only has to test against the handful of
    zones that overlap that cell.

    IMPORTANT: this has to run on the RAW pickup coordinates, before the
    ST_Contains join collapses everything to zone centroids. If it runs
    after the centroid step, every record in a zone shares the exact same
    point, so there'd only be ~260 distinct cell keys (one per zone) and the
    repartition does basically nothing. Learned that the hard way - the
    first version partitioned post-centroid and the locality gain vanished.

    (Looked at a geohash library instead of hand-rolling the grid math, but
    didn't want another dependency for something this small. Fixed 0.01 deg
    cells for now - could go variable-size by pickup density later if this
    ever becomes the bottleneck.)
    """
    if num_partitions is None:
        num_partitions = int(config.SHUFFLE_PARTITIONS)

    df_with_cell = df.selectExpr(
        "*",
        f"CAST(FLOOR({lon_col} / {cell_size}) AS INT) as grid_x",
        f"CAST(FLOOR({lat_col} / {cell_size}) AS INT) as grid_y"
    )

    return df_with_cell.repartition(num_partitions, "grid_x", "grid_y")

def build_target_grid(spark):
    """Creates a mutually exclusive 10-zone spatial bounding box grid."""
    # box coordinates are just hand-picked to sit over Manhattan - not tied
    # to any real dataset, just a synthetic "region of interest" for the
    # join to filter against. Could swap in real neighborhood polygons here
    # if the grid needed to mean something specific later.
    spark.sql("""
        SELECT ST_PolygonFromEnvelope(
            -74.05 + (id * 0.01), 40.70,
            -74.05 + ((id + 1) * 0.01), 40.80
        ) as target_box
        FROM RANGE(10)
    """).createOrReplaceTempView("target_grid")
