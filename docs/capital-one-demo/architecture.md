# From payment alert to verified change

Only synthetic events are used. Spark, not Devin, builds the index. The scale benchmark runs on Amazon EMR.

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'fontFamily': 'Arial', 'fontSize': '22px', 'lineColor': '#475569'}, 'block': {'padding': 36}}}%%
block-beta
    columns 5
    prepare["STORE & PREPARE"]:2 investigate["INVESTIGATE"] verify["TEST & VERIFY"]:2
    raw["S3: raw events"] index["S3: IndexTables<br/>companion"] search["Raw payment<br/>event search"] space:2
    spark["Spark"] space:2 watch["Bot: C1 demo prep<br/>Watch times and errors"] decide["Decide:<br/>investigate or tune"]
    space snow["Snowflake:<br/>daily summaries"] alert["Payment alert"] space pr["Open a pull request"]
    space:3 rerun["Verify with a rerun"] space

    raw --> spark
    spark --> index
    spark --> snow
    index --> search
    snow --> alert
    search --> watch
    alert --> watch
    watch --> decide
    decide --> pr
    pr --> rerun
    rerun -- "Results" --> watch

    classDef heading fill:#172235,stroke:#172235,color:#fff,font-weight:bold
    classDef data fill:#eaf3ff,stroke:#1d4ed8,color:#102449
    classDef compute fill:#f1f5f9,stroke:#475569,color:#172235
    classDef agent fill:#ecfdf5,stroke:#047857,color:#103d30
    class prepare,investigate,verify heading
    class raw,index,snow data
    class spark,search,alert compute
    class watch,decide,pr,rerun agent
```
