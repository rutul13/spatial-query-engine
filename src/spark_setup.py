from pyspark.sql import SparkSession
import config

def get_sedona_spark_session(app_name="Modular-Spatial-Engine"):
    """
    Initializes and returns a Spark session configured for 
    Apache Sedona spatial extensions and strict memory throttling.
    """
    # sedona.global.indextype: pinned to R-Tree explicitly. Sedona picks its
    # own default index type otherwise, and that default isn't the same
    # across every version - don't want to depend on it silently changing.
    #
    # enableVectorizedReader=false: the fast columnar reader throws
    # SchemaColumnConvertNotSupportedException on the 2024 PULocationID
    # BIGINT/INT32 schema drift (see the loop comment in process_modern_data,
    # spatial_modules.py). Slower reads, but it doesn't crash on mixed schemas.
    spark = SparkSession.builder \
        .appName(app_name) \
        .master("spark://spark-master:7077") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .config("spark.kryo.registrator", "org.apache.sedona.core.serde.SedonaKryoRegistrator") \
        .config("spark.sql.extensions", "org.apache.sedona.sql.SedonaSqlExtensions") \
        .config("sedona.global.indextype", "rtree") \
        .config("spark.sql.parquet.enableVectorizedReader", "false") \
        .config("spark.sql.files.maxPartitionBytes", config.MAX_PARTITION_BYTES) \
        .config("spark.sql.shuffle.partitions", config.SHUFFLE_PARTITIONS) \
        .getOrCreate()
        
    spark.sparkContext.setLogLevel("WARN")
    return spark
