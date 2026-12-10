# From payment alert to verified change

Synthetic demo data only. Solid lines show data and evidence; dashed lines show Devin’s actions and the next measurement.

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'fontFamily': 'Arial', 'fontSize': '20px', 'lineColor': '#475569', 'clusterBkg': '#ffffff', 'clusterBorder': '#cbd5e1'}, 'flowchart': {'htmlLabels': false, 'nodeSpacing': 18, 'rankSpacing': 40, 'padding': 18}}}%%
flowchart LR
    subgraph inputs["Store and prepare"]
        direction TB
        raw["Amazon S3<br/>Synthetic raw events"]
        spark["Spark<br/>Build index and roll up events"]
        index["Amazon S3<br/>IndexTables companion"]
        snow["Snowflake<br/>Daily payment summaries"]
        raw --> spark
        spark --> index & snow
    end

    subgraph investigate["Investigate"]
        direction TB
        search["Case search<br/>Find matching events"]
        alert["Payment alert<br/>Spot a failure spike"]
        signals["Evidence<br/>Timings, failures and parity"]
        search & alert --> signals
    end

    subgraph improve["Test and verify"]
        direction TB
        bot["Devin Bot · C1 demo prep<br/>Choose what to test"]
        changes["Test a configuration<br/>or propose a bug-fix PR"]
        bench["Rerun the benchmark<br/>Compare before and after"]
        bot -.-> changes
        changes -.-> bench
    end

    inputs --> investigate
    investigate --> improve
    improve -.->|New measurements| investigate

    classDef data fill:#eaf3ff,stroke:#1d4ed8,stroke-width:2px,color:#102449
    classDef compute fill:#f1f5f9,stroke:#475569,stroke-width:2px,color:#172235
    classDef agent fill:#ecfdf5,stroke:#047857,stroke-width:2px,color:#103d30
    class raw,index,snow data
    class spark,search,alert,signals compute
    class bot,changes,bench agent
```

Case search uses the IndexTables companion; the alert uses Snowflake summaries. The scale benchmark runs Spark on Amazon EMR.
