# Capital One demo — payment data storage

Only synthetic payment data is shown. Raw events stay in S3; Snowflake receives aggregates by day, product and service, not raw event records.

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'fontFamily': 'Arial', 'fontSize': '22px', 'lineColor': '#475569'}, 'flowchart': {'nodeSpacing': 38, 'rankSpacing': 62, 'wrappingWidth': 620, 'padding': 22, 'curve': 'linear'}}}%%
flowchart LR
    raw["<b>S3 · Raw payment events</b><br/>devin-capone-support-search-438468714515<br/><br/>payment-events/v1/data/<br/>payment-events/v1-live-release-v1-2026-01-15/data/<br/><br/>Zstandard Parquet · no day folders"]
    spark["<b>Spark</b>"]
    index["<b>S3 · IndexTables companion</b><br/>Same bucket and dataset prefixes<br/><br/>companion-text/ · HYBRID<br/>companion-text-parquet-only/ · PARQUET_ONLY<br/><br/>splits/ · index files<br/>_transaction_log/ · metadata"]
    snow["<b>Snowflake · Payment summaries</b><br/>CAPONE_DEMO.PAYMENT_EVENTS_DEMO<br/><br/>DAILY_SUMMARY<br/><br/>One row per day, product and service"]

    raw --> spark
    spark --> index
    spark --> snow

    classDef data fill:#eaf3ff,stroke:#1d4ed8,color:#102449,stroke-width:2px
    classDef compute fill:#f1f5f9,stroke:#475569,color:#172235,stroke-width:2px
    class raw,index,snow data
    class spark compute
```

The baseline has both text companion layouts; the live-release build uses HYBRID. The base path has Parquet part files directly under `data/`, not Hive-style day partitions. The live release stores one day under its own prefix.

Storage sources on the [demo branch](https://github.com/alex-baker-cdm/indextables_spark/tree/devin/task-2-capone-support-search-demo/demo/case-search): `engines.py` defines the baseline path, Parquet layout, companion paths and summary grouping; `live_release.py` defines the live path and companion build; `README.md` and `runbooks/summary_anomaly.md` give the configured Snowflake table. `docs/reference/protocol.md` describes the companion layout.

Operational storage is separate from the payment data flow shown here: `agent_state.py` uses `QUERY_TELEMETRY`, `AGENT_EVENTS`, `AGENT_DECISIONS`, `AGENT_FINDINGS`, `AGENT_SNAPSHOTS` and `AGENT_REHEARSALS` in the same Snowflake schema.
