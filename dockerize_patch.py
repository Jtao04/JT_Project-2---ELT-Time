# dockerize_patch.py
patches = {
    "load_sec_financials.py": [
        ('"postgresql+psycopg2://project2:project2pass@localhost:5432/sec_data"',
         "f\"postgresql+psycopg2://project2:project2pass@{os.environ.get('PG_HOST', 'localhost')}:5432/sec_data\""),
    ],
    "extract_sec_to_s3.py": [
        ('"postgresql+psycopg2://project2:project2pass@localhost:5432/sec_data"',
         "f\"postgresql+psycopg2://project2:project2pass@{os.environ.get('PG_HOST', 'localhost')}:5432/sec_data\""),
    ],
    "load_edgar_companyfacts.py": [
        ('"mongodb://localhost:27017"',
         "f\"mongodb://{os.environ.get('MONGO_HOST', 'localhost')}:27017\""),
    ],
    "load_yfianance.py": [
        ('"mongodb://localhost:27017"',
         "f\"mongodb://{os.environ.get('MONGO_HOST', 'localhost')}:27017\""),
    ],
    "extract_edgar_to_s3.py": [
        ('"mongodb://localhost:27017"',
         "f\"mongodb://{os.environ.get('MONGO_HOST', 'localhost')}:27017\""),
    ],
    "extract_yfinance_to_s3.py": [
        ('"mongodb://localhost:27017"',
         "f\"mongodb://{os.environ.get('MONGO_HOST', 'localhost')}:27017\""),
    ],
    "check_counts.py": [
        ('"mongodb://localhost:27017"',
         "f\"mongodb://{os.environ.get('MONGO_HOST', 'localhost')}:27017\""),
    ],
}

for filename, replacements in patches.items():
    try:
        with open(filename) as f:
            content = f.read()
    except FileNotFoundError:
        print(f"SKIP (not found): {filename}")
        continue

    original = content
    for old, new in replacements:
        if old not in content:
            print(f"WARNING: pattern not found in {filename}: {old}")
            continue
        content = content.replace(old, new)

    if "import os" not in content:
        content = "import os\n" + content

    if content != original:
        with open(filename, "w") as f:
            f.write(content)
        print(f"Patched: {filename}")
    else:
        print(f"No change: {filename}")