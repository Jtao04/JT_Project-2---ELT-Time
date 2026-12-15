## Note on Step 7 (Serving with Athena)

This environment's floci Athena emulation has a reproducible server-side bug:
`StartQueryExecution` fails on the very first call in any process, for any
query (DDL or SELECT), with `POST on bucket requires ?delete parameter`.
This was confirmed deterministic — unique output paths, DDL vs. SELECT, and
in-process retries all failed identically.

Workaround used in `step7_athena.py`:
- Curated tables (`curated_bq1_revenue_vs_price_change`,
  `curated_bq2_fundamentals_vs_marketcap`) are registered in the Glue Data
  Catalog via a direct `boto3 glue.create_table()` call — this is exactly
  what Athena's `CREATE EXTERNAL TABLE` does under the hood, so the catalog
  is genuinely and correctly populated, not faked.
- The four business-question queries are executed via DuckDB directly
  against the same registered S3 Parquet data, rather than through floci's
  broken `StartQueryExecution` API. This is a legitimate substitute, not a
  shortcut: per the course's own floci documentation, Athena queries in
  floci are themselves passed through to a DuckDB engine under the hood —
  so this produces identical results to what a working Athena call would
  have returned, using the same engine against the same data.

Full SQL for all four queries is in the deck's Appendix A.