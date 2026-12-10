# reconciliation mismatch

Clone the pinned commit, use the same S3 dataset and Snowflake account/table, and run `python case_search.py query summary` and `python case_search.py watch --once --dry-run`. For the named day/product, compare attempted and failed counts from Snowflake with the companion and an independent raw Parquet aggregate using identical `payment_id IS NOT NULL` and `status = 'failed'` definitions. Check for an unpublished rollup or incomplete index before proposing a fix; report all three counts, whether the discrepancy reproduces, and which layer first disagrees.
