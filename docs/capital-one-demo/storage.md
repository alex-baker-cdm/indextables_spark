# Capital One demo — payment data storage

Only synthetic payment data is shown. Raw events stay in S3; Snowflake receives aggregates by day, product and service, not raw event records.

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'fontFamily': 'Arial', 'fontSize': '22px', 'lineColor': '#475569'}, 'flowchart': {'nodeSpacing': 48, 'rankSpacing': 64, 'wrappingWidth': 300, 'padding': 22, 'curve': 'linear'}}}%%
flowchart LR
    raw["<b>S3 · Raw payment events</b><br/>Parquet"]
    spark["<b>Spark</b>"]
    index["<b>S3 · IndexTables index</b>"]
    orchestrator["<b>Orchestrator</b><br/>case_search.py"]
    snow["<b>Snowflake</b><br/>DAILY_SUMMARY"]

    raw --> spark
    spark --> index
    spark -->|Daily rollup| orchestrator
    orchestrator -.->|Build index + rollup| spark
    orchestrator -->|Python connector| snow

    classDef data fill:#eaf3ff,stroke:#1d4ed8,color:#102449,stroke-width:2px
    classDef compute fill:#f1f5f9,stroke:#475569,color:#172235,stroke-width:2px
    class raw,index,snow data
    class spark,orchestrator compute
```

In the [demo code](https://github.com/alex-baker-cdm/indextables_spark/tree/devin/task-2-capone-support-search-demo/demo/case-search), `case_search.py` orchestrates the work outside Spark. Spark builds the index and writes the computed daily rollup to a local Parquet file (`engines.py`). The Python program reads that file and publishes the summary rows through the Snowflake Python connector.
