"""Core utilities with Delta Spark configuration."""

import os
import yaml
import logging
import time
from functools import wraps
from pyspark.sql import SparkSession

_logger = None

def timing_decorator(func):
    @wraps(func)
    def wrapper(*args, **kwargs):
        logger = get_logger()
        start = time.time()
        logger.info(f"Starting: {func.__name__}")
        result = func(*args, **kwargs)
        elapsed = time.time() - start
        logger.info(f"Completed: {func.__name__} in {elapsed:.2f}s")
        return result
    return wrapper

def get_spark_session():
    """Create SparkSession with Delta Lake support."""
    from delta import configure_spark_with_delta_pip
    
    builder = SparkSession.builder \
        .appName("NedbankDEPipeline") \
        .master("local[2]") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.ui.enabled", "false")
    
    # Configure with Delta Spark
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    return spark

def get_logger():
    global _logger
    if _logger is None:
        logging.basicConfig(
            level=logging.INFO,
            format='%(asctime)s | %(levelname)s | %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )
        _logger = logging.getLogger(__name__)
    return _logger

def load_config():
    config_paths = [
        "/data/config/pipeline_config.yaml",
        "config/pipeline_config.yaml"
    ]
    for path in config_paths:
        if os.path.exists(path):
            with open(path, 'r') as f:
                return yaml.safe_load(f)
    raise FileNotFoundError("Pipeline configuration not found")

def write_delta(df, path, mode="overwrite"):
    df.write.format("delta").mode(mode).save(path)
    get_logger().info(f"Written to {path}")

def read_delta(spark, path):
    if os.path.exists(path):
        return spark.read.format("delta").load(path)
    return None

def deduplicate(df, keys):
    from pyspark.sql.functions import row_number
    from pyspark.sql.window import Window
    window = Window.partitionBy(*keys).orderBy(df["ingestion_timestamp"].desc())
    return df.withColumn("rn", row_number().over(window)) \
             .filter("rn = 1") \
             .drop("rn")

def surrogate_key(df, natural_key, key_name="sk"):
    from pyspark.sql.functions import sha2, coalesce, lit
    return df.withColumn(key_name, 
                        sha2(coalesce(df[natural_key], lit("")), 256).cast("bigint"))
