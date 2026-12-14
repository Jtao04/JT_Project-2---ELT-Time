# patch_warehouse.py
files = [
    "clean_sec.py", "clean_edgar.py", "clean_yfinance.py",
    "curate_bq1.py", "curate_bq2.py", "validate.py",
]

old = '.config("spark.sql.catalog.local.warehouse", "./warehouse")'
new = '.config("spark.sql.catalog.local.warehouse", os.environ.get("WAREHOUSE_PATH", "./warehouse"))'

for filename in files:
    try:
        with open(filename) as f:
            content = f.read()
    except FileNotFoundError:
        print(f"SKIP (not found): {filename}")
        continue

    if old not in content:
        print(f"WARNING: pattern not found in {filename}")
        continue

    content = content.replace(old, new)
    if "import os" not in content:
        content = "import os\n" + content

    with open(filename, "w") as f:
        f.write(content)
    print(f"Patched: {filename}")