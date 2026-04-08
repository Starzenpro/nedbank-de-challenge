# Nedbank DE Challenge Submission

## Medallion Pipeline Implementation

- **Bronze**: Raw ingestion with audit columns
- **Silver**: Deduplication, DQ flagging, data standardisation
- **Gold**: Dimensional model with surrogate keys

## Build & Run

```bash
docker build -t nedbank-submission .
docker run --rm --memory=2g --cpus=2 -v /path/to/data:/data nedbank-submission
# List all files
ls -la
echo "---"
ls -la pipeline/
echo "---"
ls -la config/

# Count lines of code (optional)
find . -name "*.py" -exec wc -l {} \; | awk '{sum+=$1} END {print "Total Python lines:", sum}'
# Create test data directory
mkdir -p ~/test-data/input
mkdir -p ~/test-data/config
mkdir -p ~/test-data/output

# Copy config to test directory
cp config/*.yaml ~/test-data/config/

# Create minimal test CSV for accounts
cat > ~/test-data/input/accounts.csv << 'EOF'
account_id,customer_ref,account_type,account_status,open_date,product_tier,digital_channel,credit_limit,current_balance,last_activity_date
acc_001,cust_001,SAVINGS,ACTIVE,2024-01-15,BASIC,APP,,5000.00,2024-12-01
acc_002,cust_002,TRANSACTIONAL,ACTIVE,2024-02-20,STANDARD,APP,,2500.00,2024-12-02
