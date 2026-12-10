# route parity mismatch

Clone the pinned commit, configure the dataset and IndexTables JAR from the event, and run `python case_search.py --index-build '<version>' watch --once --dry-run`, then compare exact IDs from the HYBRID and PARQUET_ONLY route to Spark Parquet for the stated date and phrase. Repeat without the date bound as a control; compare the Spark physical plans and rerun with the PR #3 JAR to test whether Spark-side timestamp filtering restores parity. Record both counts, the JAR commit, and the fix link; do not select a route that fails parity.
