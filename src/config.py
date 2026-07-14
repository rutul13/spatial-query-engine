# Configuration parameters for the Spatial Engine
SHAPEFILE_PATH = "/opt/bitnami/spark/data/sample/taxi_zones/taxi_zones"
PARQUET_GLOB_PATH = "/opt/bitnami/spark/data/sample/*.parquet"

# Spark Performance & Memory Tuning
MAX_PARTITION_BYTES = "33554432"  # 32MB Micro-batches. To change it to 64MB Micro-batches, comment out this line and ...
# MAX_PARTITION_BYTES = "67108864"        # ...uncomment this line
SHUFFLE_PARTITIONS = "200"