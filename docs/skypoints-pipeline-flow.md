```mermaid
%%{init: {
  "flowchart": {
    "htmlLabels": true,
    "nodeSpacing": 80,
    "rankSpacing": 85,
    "padding": 20,
    "wrappingWidth": 240
  },
  "themeVariables": {
    "fontSize": "16px"
  }
}}%%

flowchart TB
    SOURCE["Upstream Source<br/>System"]

    MEMBER_FILE["Global Member PSV<br/>Dated file<br/>One row per member"]
    REDEMPTION_FILE["Redemption JSON<br/>Dated nested file<br/>Many transactions"]
    VOLUME["Unity Catalog<br/>Landing Volume"]

    SOURCE -->|Daily feed 1| MEMBER_FILE
    SOURCE -->|Daily feed 2| REDEMPTION_FILE
    MEMBER_FILE --> VOLUME
    REDEMPTION_FILE --> VOLUME

    subgraph WORKFLOW["Databricks Daily Workflow"]
        direction TB

        subgraph BRONZE["BRONZE — Preserve raw data"]
            direction LR

            INGEST_MEMBERS["ingest_members<br/>Read text lines<br/>Add metadata"]
            BRONZE_MEMBERS[("Bronze Members<br/>Raw rows<br/>+ lineage")]

            INGEST_REDEMPTIONS["ingest_redemptions<br/>Read whole file<br/>Add metadata"]
            BRONZE_REDEMPTIONS[("Bronze Redemptions<br/>Raw JSON<br/>+ lineage")]

            INGEST_MEMBERS -->|Delta append| BRONZE_MEMBERS
            INGEST_REDEMPTIONS -->|Delta append| BRONZE_REDEMPTIONS
        end

        subgraph SILVER["SILVER — Clean and standardize"]
            direction TB

            MEMBER_PROCESS["silver_members<br/>Split pipe fields<br/>Convert dates<br/>Validate values<br/>Age + stale flag<br/>Deduplicate<br/>MERGE by member ID"]

            REDEMPTION_PROCESS["silver_redemptions<br/>Parse JSON<br/>Explode members<br/>Explode transactions<br/>Validate values<br/>MERGE by txn ID"]

            SILVER_MEMBERS[("Silver Members<br/>One latest row<br/>per member")]
            MEMBER_REJECTIONS[("Member Rejections<br/>Raw row<br/>+ reason")]

            SILVER_REDEMPTIONS[("Silver Redemptions<br/>One row<br/>per transaction")]
            REDEMPTION_REJECTIONS[("Redemption<br/>Rejections<br/>Raw JSON + reason")]

            MEMBER_PROCESS -->|Valid| SILVER_MEMBERS
            MEMBER_PROCESS -->|Invalid| MEMBER_REJECTIONS

            REDEMPTION_PROCESS -->|Valid| SILVER_REDEMPTIONS
            REDEMPTION_PROCESS -->|Invalid| REDEMPTION_REJECTIONS
        end

        subgraph GOLD["GOLD — Business-ready data"]
            direction TB

            COUNTRY_CONFIG[("Country Config<br/>Code → target")]

            GOLD_PROCESS["gold_members<br/>Select changed rows<br/>Delete old country<br/>Insert new country"]

            INDIA[("India<br/>members_india")]
            USA[("USA<br/>members_usa")]
            PHILIPPINES[("Philippines<br/>members_philippines")]
            CANADA[("Canada<br/>members_canada")]
            AUSTRALIA[("Australia<br/>members_australia")]

            REDEMPTION_VIEW[("Member Redemption<br/>View<br/>Transaction + member")]

            COUNTRY_CONFIG --> GOLD_PROCESS
            GOLD_PROCESS --> INDIA
            GOLD_PROCESS --> USA
            GOLD_PROCESS --> PHILIPPINES
            GOLD_PROCESS --> CANADA
            GOLD_PROCESS --> AUSTRALIA
        end

        subgraph QUALITY["QUALITY AND TESTS"]
            direction LR

            QUALITY_PROCESS["Data Quality<br/>Duplicates<br/>Missing values<br/>Orphans<br/>Gold consistency"]

            QUALITY_RESULTS[("Quality Results<br/>Failed rows<br/>by batch")]

            SAMPLE_VALIDATION["Sample Validation<br/>Assert all expected<br/>pipeline outcomes"]

            QUALITY_PROCESS --> QUALITY_RESULTS
            QUALITY_RESULTS --> SAMPLE_VALIDATION
        end
    end

    VOLUME -->|Member path| INGEST_MEMBERS
    VOLUME -->|JSON path| INGEST_REDEMPTIONS

    BRONZE_MEMBERS --> MEMBER_PROCESS
    BRONZE_REDEMPTIONS --> REDEMPTION_PROCESS

    SILVER_MEMBERS -->|Changed members| GOLD_PROCESS
    SILVER_MEMBERS -->|LEFT JOIN<br/>member ID| REDEMPTION_VIEW
    SILVER_REDEMPTIONS --> REDEMPTION_VIEW

    SILVER_MEMBERS --> QUALITY_PROCESS
    SILVER_REDEMPTIONS --> QUALITY_PROCESS
    INDIA --> QUALITY_PROCESS
    USA --> QUALITY_PROCESS
    PHILIPPINES --> QUALITY_PROCESS
    CANADA --> QUALITY_PROCESS
    AUSTRALIA --> QUALITY_PROCESS

    MEMBER_REJECTIONS --> SAMPLE_VALIDATION
    REDEMPTION_REJECTIONS --> SAMPLE_VALIDATION
    REDEMPTION_VIEW --> SAMPLE_VALIDATION

    subgraph SCENARIOS["Three-Day Demonstration"]
        direction LR

        DAY1["Day 1<br/>Valid baseline<br/>150 members<br/>9 transactions"]

        DAY2["Day 2<br/>Quarantine proof<br/>5 bad members<br/>3 bad transactions"]

        DAY3["Day 3<br/>Latest record wins<br/>Jacob: AU → IND<br/>AU: 30 → 29<br/>IND: 30 → 31<br/>140 stale<br/>10 non-stale"]

        DAY1 --> DAY2
        DAY2 --> DAY3
    end

    SAMPLE_VALIDATION --> SCENARIOS

    classDef source fill:#e0f2fe,stroke:#0369a1,stroke-width:2px,color:#0f172a;
    classDef file fill:#eff6ff,stroke:#2563eb,stroke-width:2px,color:#0f172a;
    classDef bronze fill:#fef3c7,stroke:#d97706,stroke-width:2px,color:#0f172a;
    classDef silver fill:#dbeafe,stroke:#2563eb,stroke-width:2px,color:#0f172a;
    classDef rejection fill:#fee2e2,stroke:#dc2626,stroke-width:2px,color:#0f172a;
    classDef gold fill:#dcfce7,stroke:#16a34a,stroke-width:2px,color:#0f172a;
    classDef quality fill:#f3e8ff,stroke:#9333ea,stroke-width:2px,color:#0f172a;
    classDef scenario fill:#f8fafc,stroke:#475569,stroke-width:2px,color:#0f172a;

    class SOURCE source;
    class MEMBER_FILE,REDEMPTION_FILE,VOLUME file;
    class INGEST_MEMBERS,INGEST_REDEMPTIONS,BRONZE_MEMBERS,BRONZE_REDEMPTIONS bronze;
    class MEMBER_PROCESS,REDEMPTION_PROCESS,SILVER_MEMBERS,SILVER_REDEMPTIONS silver;
    class MEMBER_REJECTIONS,REDEMPTION_REJECTIONS rejection;
    class COUNTRY_CONFIG,GOLD_PROCESS,INDIA,USA,PHILIPPINES,CANADA,AUSTRALIA,REDEMPTION_VIEW gold;
    class QUALITY_PROCESS,QUALITY_RESULTS,SAMPLE_VALIDATION quality;
    class DAY1,DAY2,DAY3 scenario;
```
