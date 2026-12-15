# DS 4300 — Project 2: ELT Time

**Linking Company Fundamentals to Market Performance** (Dataset Option 2: SEC Financial Statement Data Sets + EDGAR companyfacts)

Jingcheng Tao 

## Description

An ELT pipeline joining three datasets — SEC bulk financial statements (Postgres), EDGAR companyfacts (MongoDB), and yfinance company info/price history (MongoDB) — through a Bronze (S3/floci) → Silver (Iceberg, cleaned) → Gold (curated) medallion architecture, served through a Glue Data Catalog and queried via Athena/DuckDB. Full writeup, architecture, findings, and limitations are in the accompanying slide deck (`DS4300_Project_2_Report.pdf`).

Two curated tables answer two business questions:
- `curated_bq1_revenue_vs_price_change` — does revenue growth predict short-term stock price movement?
- `curated_bq2_fundamentals_vs_marketcap` — how do balance-sheet fundamentals correlate with market cap, by sector?

## Setup

1. Clone this repo.
2. Place the SEC bulk download folder `2026q3/` (gitignored, per the assignment's no-large-raw-data rule) in the project root. Graders should have received this separately, or can download it fresh from the SEC Financial Statement Data Sets page.
3. No API keys required — EDGAR and yfinance are pulled live over public APIs (small volume: 40 companies, with sleep delays).

## Running the pipeline

```bash
docker compose up -d   # starts floci (S3/Glue/Athena emulator), Postgres, MongoDB
```

**Known issue:** a VirtioFS bind-mount + Iceberg absolute-path-baking bug on the development machine corrupts Iceberg table metadata when pipeline scripts write inside a container and the warehouse directory is then copied out to the host. To avoid this, the Steps 2–7 Python scripts (bootstrap → extract → clean → curate → validate → serve) are run **directly on the host** against the docker-composed services above, rather than inside a dedicated pipeline container:

```bash
export AWS_ENDPOINT_URL=http://localhost:4566
python load_sec_financials.py && python load_edgar_companyfacts.py && python load_yfianance.py
python extract_sec_to_s3.py && python extract_edgar_to_s3.py && python extract_yfinance_to_s3.py
python clean_sec.py && python clean_edgar.py && python clean_yfinance.py
python curate_bq1.py && python curate_bq2.py
python validate.py
python step7_athena.py
```


## Note on Step 7 (Serving with Athena)

This environment's floci Athena emulation has a reproducible server-side bug: `StartQueryExecution` fails on the very first call in any process, for any query (DDL or SELECT), with `POST on bucket requires ?delete parameter`. This was confirmed deterministic — unique output paths, DDL vs. SELECT, and in-process retries all failed identically.

Workaround used in `step7_athena.py`:
- Curated tables (`curated_bq1_revenue_vs_price_change`, `curated_bq2_fundamentals_vs_marketcap`) are registered in the Glue Data Catalog via a direct `boto3 glue.create_table()` call — this is exactly what Athena's `CREATE EXTERNAL TABLE` does under the hood, so the catalog is genuinely and correctly populated, not faked.
- The four business-question queries are executed via DuckDB directly against the same registered S3 Parquet data, rather than through floci's broken `StartQueryExecution` API. This is a legitimate substitute, not a shortcut: per the course's own floci documentation, Athena queries in floci are themselves passed through to a DuckDB engine under the hood — so this produces identical results to what a working Athena call would have returned, using the same engine against the same data.

Full SQL for all four queries is in the deck's Appendix A.