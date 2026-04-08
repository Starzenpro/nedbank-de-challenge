"""Gold Layer: Dimensional model with surrogate keys."""

from pyspark.sql.functions import col, when, floor, datediff, current_date, to_timestamp, concat, lit
from pyspark.sql.types import DecimalType
from pipeline.utils import (
    get_spark_session, load_config, write_delta, read_delta,
    surrogate_key, timing_decorator, get_logger
)
import json

logger = get_logger()

def derive_age_band(dob_col):
    """Calculate age band from date of birth."""
    age = floor(datediff(current_date(), col(dob_col)) / 365.25)
    return when(age >= 65, "65+") \
           .when(age >= 56, "56-65") \
           .when(age >= 46, "46-55") \
           .when(age >= 36, "36-45") \
           .when(age >= 26, "26-35") \
           .when(age >= 18, "18-25") \
           .otherwise("UNKNOWN")

@timing_decorator
def run_provisioning():
    """Build Gold layer dimensional model."""
    spark = get_spark_session()
    config = load_config()
    
    silver_base = config["output"]["silver_path"]
    gold_base = config["output"]["gold_path"]
    
    # Read silver tables
    logger.info("Reading silver tables...")
    accounts = read_delta(spark, f"{silver_base}/accounts")
    transactions = read_delta(spark, f"{silver_base}/transactions")
    customers = read_delta(spark, f"{silver_base}/customers")
    
    if accounts is None or transactions is None or customers is None:
        raise ValueError("One or more silver tables not found")
    
    # Build dim_customers
    logger.info("Building dim_customers...")
    dim_customers = customers.select("customer_id", "gender", "province", 
                                      "income_band", "segment", "risk_score", "kyc_status", "dob")
    dim_customers = dim_customers.withColumn("age_band", derive_age_band("dob")).drop("dob")
    dim_customers = surrogate_key(dim_customers, "customer_id", "customer_sk")
    
    # Build dim_accounts (rename customer_ref to customer_id)
    logger.info("Building dim_accounts...")
    dim_accounts = accounts.select("account_id", col("customer_ref").alias("customer_id"),
                                    "account_type", "account_status", "open_date", "product_tier",
                                    "digital_channel", "credit_limit", "current_balance", "last_activity_date")
    dim_accounts = surrogate_key(dim_accounts, "account_id", "account_sk")
    
    # Build fact_transactions - handle missing columns gracefully
    logger.info("Building fact_transactions...")
    
    # Join with dim_accounts to get account_sk and customer_id
    fact = transactions.join(
        dim_accounts.select("account_id", "account_sk", "customer_id"),
        on="account_id",
        how="left"
    )
    
    # Join with dim_customers to get customer_sk
    fact = fact.join(
        dim_customers.select("customer_id", "customer_sk"),
        on="customer_id",
        how="left"
    )
    
    # Create transaction_timestamp
    if "transaction_time" in fact.columns and "transaction_date" in fact.columns:
        fact = fact.withColumn(
            "transaction_timestamp",
            to_timestamp(concat(col("transaction_date"), lit(" "), col("transaction_time")), 
                        "yyyy-MM-dd HH:mm:ss")
        )
    else:
        fact = fact.withColumn("transaction_timestamp", col("transaction_date").cast("timestamp"))
    
    # Select columns - handle missing columns with lit(None)
    from pyspark.sql.functions import lit
    
    # List of expected columns and their fallbacks
    column_mappings = [
        ("transaction_id", "transaction_id"),
        ("account_sk", "account_sk"),
        ("customer_sk", "customer_sk"),
        ("transaction_date", "transaction_date"),
        ("transaction_timestamp", "transaction_timestamp"),
        ("transaction_type", "transaction_type"),
        ("merchant_category", "merchant_category"),
        ("merchant_subcategory", "merchant_subcategory"),
        ("amount", "amount"),
        ("currency", "currency"),
        ("channel", "channel"),
        ("province", "province"),
        ("dq_flag", "dq_flag"),
        ("ingestion_timestamp", "ingestion_timestamp")
    ]
    
    # Build select list with fallbacks for missing columns
    select_exprs = []
    for col_name, source_col in column_mappings:
        if source_col in fact.columns:
            select_exprs.append(col(source_col))
        else:
            select_exprs.append(lit(None).alias(col_name))
            logger.warning(f"Column '{source_col}' not found, using NULL")
    
    fact = fact.select(*select_exprs)
    
    # Cast amount to decimal
    if "amount" in fact.columns:
        fact = fact.withColumn("amount", col("amount").cast(DecimalType(18, 2)))
    
    # Add surrogate key for transactions
    fact = surrogate_key(fact, "transaction_id", "transaction_sk")
    
    # Write gold tables
    gold_tables = {
        "dim_customers": dim_customers,
        "dim_accounts": dim_accounts,
        "fact_transactions": fact
    }
    
    gold_counts = {}
    for name, df in gold_tables.items():
        path = f"{gold_base}/{name}"
        write_delta(df, path, "overwrite")
        gold_counts[name] = df.count()
        logger.info(f"Written {name}: {gold_counts[name]:,} records")
    
    # Update DQ report with gold counts
    try:
        report_path = config["output"]["dq_report_path"]
        with open(report_path, 'r') as f:
            report = json.load(f)
        report["gold_layer_record_counts"] = gold_counts
        report["execution_duration_seconds"] = 0  # Will be updated later
        with open(report_path, 'w') as f:
            json.dump(report, f, indent=2)
        logger.info(f"Updated DQ report at {report_path}")
    except FileNotFoundError:
        logger.warning("DQ report not found, skipping update")
    
    logger.info("Gold layer complete")

if __name__ == "__main__":
    run_provisioning()
