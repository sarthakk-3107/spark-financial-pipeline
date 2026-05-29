"""Factory for building configured SparkSessions.

Centralizes Spark configuration so every job in the pipeline uses
consistent performance tuning and Hive metastore settings.
"""
from pyspark.sql import SparkSession


def get_spark_session(
    app_name: str,
    master: str = "local[*]",
    enable_hive: bool = True,
    shuffle_partitions: int = 8,
) -> SparkSession:
    """Build a SparkSession with sensible defaults for this pipeline.

    Args:
        app_name: Identifier shown in the Spark UI.
        master: Spark master URL. Use 'local[*]' for tests, 'spark://...' for cluster.
        enable_hive: Whether to enable Hive metastore support (catalog tables).
        shuffle_partitions: Override the default 200 to something sane for small data.

    Returns:
        Configured SparkSession.
    """
    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        # ---- Performance tuning ----
        # 200 shuffle partitions is wasteful for small data — set per-workload
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        # Adaptive Query Execution: lets Spark coalesce shuffle partitions at runtime
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        # Skew join handling
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        # Broadcast join threshold (10 MB). Tables smaller than this get broadcast.
        .config("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))
        # ---- Storage / serialization ----
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.orc.compression.codec", "snappy")
        # ---- Streaming defaults ----
        .config("spark.sql.streaming.schemaInference", "false")
    )

    if enable_hive:
        # Local Derby-backed Hive metastore so tables persist across job runs
        builder = (
            builder.config(
                "spark.sql.warehouse.dir", "/opt/spark-data/warehouse"
            )
            .config(
                "javax.jdo.option.ConnectionURL",
                "jdbc:derby:;databaseName=/opt/spark-data/metastore_db;create=true",
            )
            .enableHiveSupport()
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
