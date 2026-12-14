#!/bin/bash
set -e

# Resolve JAVA_HOME dynamically (works regardless of container CPU arch)
export JAVA_HOME=$(dirname $(dirname $(readlink -f $(which javac))))
export PATH="$JAVA_HOME/bin:$PATH"

# Write Iceberg tables to a container-local path during the run (avoids
# macOS Docker Desktop's VirtioFS bind-mount I/O errors on heavy metadata churn)
export WAREHOUSE_PATH=/tmp/warehouse
mkdir -p "$WAREHOUSE_PATH"

echo "=== Ensuring S3 bucket exists (floci) ==="
python -c "
from s3_utils import get_s3_client, BUCKET
s3 = get_s3_client()
try:
    s3.create_bucket(Bucket=BUCKET)
    print('Created bucket', BUCKET)
except Exception as e:
    print('Bucket already exists or error (ok):', e)
"

echo "=== Step 2: Bootstrap source systems ==="
python load_sec_financials.py
python load_edgar_companyfacts.py
python load_yfianance.py

echo "=== Step 3: Extract to Bronze (S3) ==="
python extract_sec_to_s3.py
python extract_edgar_to_s3.py
python extract_yfinance_to_s3.py

echo "=== Step 4: Clean ==="
python download_raw_json.py
python flatten_edgar.py
python clean_sec.py
python clean_edgar.py
python clean_yfinance.py

echo "=== Step 5: Curate ==="
python curate_bq1.py
python curate_bq2.py

echo "=== Step 6: Validate ==="
python validate.py

echo "=== Copying warehouse back to host-visible directory ==="
mkdir -p ./warehouse
cp -r "$WAREHOUSE_PATH"/* ./warehouse/
echo "Warehouse copied to ./warehouse"

echo "=== Pipeline complete ==="