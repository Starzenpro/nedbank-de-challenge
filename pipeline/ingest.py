"""Bronze Layer: Raw data ingestion with audit columns."""

from pyspark.sql.functions import current_timestamp, lit
from pipeline.utils import get_spark_session, load_config, write_delta, timing_decorator, get_logger

logger = get_logger()

@timing_decorator
def run_ingestion():
    """Ingest source files to Bronze Delta tables."""
    spark = get_spark_session()
    config = load_config()
    
    sources = [
        ("accounts", config["input"]["accounts_path"], "csv", 
         {"header": "true", "inferSchema": "true"}),
        ("transactions", config["input"]["transactions_path"], "json", {}),
        ("customers", config["input"]["customers_path"], "csv", 
         {"header": "true", "inferSchema": "true"})
    ]
    
    bronze_base = config["output"]["bronze_path"]
    ingestion_ts = current_timestamp()
    
    for name, path, fmt, opts in sources:
        logger.info(f"Reading {name} from {path}")
        df = spark.read.format(fmt).options(**opts).load(path)
        df = df.withColumn("ingestion_timestamp", ingestion_ts) \
               .withColumn("source", lit(name))
        
        output_path = f"{bronze_base}/{name}"
        write_delta(df, output_path, "overwrite")
        logger.info(f"Ingested {df.count():,} records to {name}")
    
    logger.info("Bronze layer complete")

if __name__ == "__main__":
    run_ingestion()
