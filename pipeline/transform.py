"""Silver Layer: Data cleaning, deduplication, and DQ flagging."""

from pyspark.sql.functions import col, when, to_date, to_timestamp, lit, coalesce
from pyspark.sql.types import DecimalType
from pipeline.utils import (
    get_spark_session, load_config, write_delta, read_delta,
    deduplicate, timing_decorator, get_logger
)
import json
import time
from datetime import datetime

logger = get_logger()

def normalise_currency(df):
    """Convert currency variants to ZAR."""
    variants = ["R", "rands", "710", "zar", "ZAR"]
    return df.withColumn("currency",
        when(col("currency").isin(variants), "ZAR").otherwise(col("currency")))

def apply_dq_flags(transactions_df, accounts_df):
    """Apply all data quality rules."""
    df = transactions_df.withColumn("dq_flag", lit(None))
    
    # Create a clean set of valid account IDs for the join
    valid_accounts = accounts_df.select(col("account_id").alias("valid_account_id")).distinct()
    
    # Use a different column name to avoid ambiguity
    df = df.join(valid_accounts, df.account_id == valid_accounts.valid_account_id, "left")
    
    # Flag orphaned accounts
    df = df.withColumn("dq_flag",
        when(col("valid_account_id").isNull(), lit("ORPHANED_ACCOUNT"))
        .otherwise(col("dq_flag")))
    df = df.drop("valid_account_id")
    
    # Currency normalisation
    df = normalise_currency(df)
    df = df.withColumn("dq_flag",
        when(col("currency") != "ZAR", lit("CURRENCY_VARIANT"))
        .otherwise(col("dq_flag")))
    
    # Amount type check - handle both string and numeric
    df = df.withColumn("_amt_num", 
        when(col("amount").cast("string").rlike("^[0-9.]+$"), col("amount").cast(DecimalType(18, 2)))
        .otherwise(lit(None)))
    
    df = df.withColumn("dq_flag",
        when(col("amount").isNotNull() & col("_amt_num").isNull(), lit("TYPE_MISMATCH"))
        .otherwise(col("dq_flag")))
    df = df.withColumn("amount", coalesce(col("_amt_num"), col("amount"))).drop("_amt_num")
    
    # Date format check
    if "transaction_date" in df.columns:
        df = df.withColumn("_original_date", col("transaction_date"))
        # Try multiple date formats
        date_formats = ["yyyy-MM-dd", "dd/MM/yyyy", "yyyyMMdd"]
        parsed_date = None
        for fmt in date_formats:
            if parsed_date is None:
                parsed_date = to_date(col("transaction_date"), fmt)
            else:
                parsed_date = coalesce(parsed_date, to_date(col("transaction_date"), fmt))
        
        df = df.withColumn("transaction_date", parsed_date)
        df = df.withColumn("dq_flag",
            when(col("_original_date").isNotNull() & col("transaction_date").isNull(), lit("DATE_FORMAT"))
            .otherwise(col("dq_flag")))
    
    return df.drop("_original_date")

@timing_decorator
def run_transformation():
    """Transform Bronze to Silver layer."""
    spark = get_spark_session()
    config = load_config()
    
    bronze_base = config["output"]["bronze_path"]
    silver_base = config["output"]["silver_path"]
    
    # Read bronze tables
    logger.info("Reading bronze tables...")
    accounts = read_delta(spark, f"{bronze_base}/accounts")
    transactions = read_delta(spark, f"{bronze_base}/transactions")
    customers = read_delta(spark, f"{bronze_base}/customers")
    
    if accounts is None or transactions is None or customers is None:
        raise ValueError("One or more bronze tables not found")
    
    source_counts = {
        "accounts_raw": accounts.count(),
        "transactions_raw": transactions.count(),
        "customers_raw": customers.count()
    }
    logger.info(f"Source counts: {source_counts}")
    
    # Deduplicate based on primary keys
    logger.info("Deduplicating tables...")
    dedup_keys = config["silver"]["deduplication_keys"]
    accounts = deduplicate(accounts, dedup_keys["accounts"])
    transactions = deduplicate(transactions, dedup_keys["transactions"])
    customers = deduplicate(customers, dedup_keys["customers"])
    
    logger.info(f"After dedup - accounts: {accounts.count()}, transactions: {transactions.count()}, customers: {customers.count()}")
    
    # Apply DQ flags to transactions
    logger.info("Applying DQ flags...")
    transactions = apply_dq_flags(transactions, accounts)
    
    # Write silver tables
    logger.info("Writing silver tables...")
    for name, df in [("accounts", accounts), ("transactions", transactions), ("customers", customers)]:
        output_path = f"{silver_base}/{name}"
        write_delta(df, output_path, "overwrite")
        logger.info(f"Written silver {name}: {df.count()} rows")
    
    # Generate DQ report
    dq_counts = transactions.filter(col("dq_flag").isNotNull()) \
        .groupBy("dq_flag").count().collect()
    
    dq_issues = []
    for row in dq_counts:
        dq_issues.append({
            "issue_type": row["dq_flag"],
            "records_affected": row["count"],
            "percentage_of_total": round(row["count"] / source_counts["transactions_raw"] * 100, 2),
            "handling_action": "FLAGGED",
            "records_in_output": row["count"]
        })
    
    report = {
        "run_timestamp": datetime.utcnow().isoformat() + "Z",
        "stage": "2",
        "source_record_counts": source_counts,
        "dq_issues": dq_issues,
        "gold_layer_record_counts": {},
        "execution_duration_seconds": 0
    }
    
    report_path = config["output"]["dq_report_path"]
    with open(report_path, 'w') as f:
        json.dump(report, f, indent=2)
    logger.info(f"DQ report written to {report_path}")
    
    logger.info("Silver layer complete")

if __name__ == "__main__":
    run_transformation()
