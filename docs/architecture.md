# AWS Lakehouse Architecture

## 1. Overview

The AWS Medallion Lakehouse is an end-to-end data engineering POC that processes e-commerce and marketing data for business analytics.

The architecture uses Amazon S3 for storage, AWS Glue for transformation, Apache Iceberg for curated tables, and Amazon Athena and QuickSight for analytics.

## 2. Reference Architecture

```mermaid
flowchart TD
    subgraph Sources
        PG[Amazon RDS PostgreSQL]
        MF[Marketing Funnel Data]
    end

    subgraph Ingestion
        DMS[AWS DMS]
        LAMBDA[AWS Lambda]
    end

    subgraph Bronze["Bronze Layer"]
        BP[Raw E-commerce Parquet]
        BC[Marketing CSV Files]
    end

    subgraph Silver["Silver Layer"]
        ES[E-commerce Glue Job]
        MS[Marketing Glue Job]
        SI[Silver Iceberg Tables]
        QE[Quarantine Datasets]
    end

    subgraph Gold["Gold Layer"]
        G[Gold Glue Job]
        DIM[Dimension Tables]
        FACT[Fact Tables]
    end

    subgraph Analytics
        ATH[Amazon Athena]
        QS[Amazon QuickSight]
    end

    PG --> DMS
    MF --> LAMBDA
    DMS --> BP
    LAMBDA --> BC

    BP --> ES
    BC --> MS
    ES --> SI
    MS --> SI
    ES --> QE
    MS --> QE

    SI --> G
    G --> DIM
    G --> FACT

    DIM --> ATH
    FACT --> ATH
    ATH --> QS
```

## 3. Medallion Layers

### 3.1 Bronze Layer

The Bronze layer stores raw source data in Amazon S3.

| Source | Ingestion | Format |
|---|---|---|
| PostgreSQL | AWS DMS full load and CDC | Parquet |
| Marketing funnel | AWS Lambda-generated exports | CSV |

Key characteristics

- Retains raw source records.
- Preserves DMS operation codes for CDC processing.
- Supports source-level investigation and reprocessing.
- Uses AWS Glue crawlers for metadata discovery.

### 3.2 Silver Layer

The Silver layer contains validated and standardized datasets stored as Apache Iceberg tables.

Two AWS Glue PySpark jobs handle processing.

| Job | Responsibility |
|---|---|
| E-commerce Silver | Process database CDC records and validate relational data |
| Marketing Silver | Process new CSV files and validate leads and closed deals |

Processing includes

1. Read new source files.
2. Standardize data types and text values.
3. Apply validation rules.
4. Check foreign-key relationships.
5. Write rejected records to quarantine datasets.
6. Merge valid records into Iceberg tables.
7. Record processing progress.

The e-commerce job uses custom checkpoints, while the marketing job uses Glue job bookmarks.

### 3.3 Gold Layer

The Gold layer organizes curated data into a dimensional model.

It contains seven dimensions and five fact tables.

The dimensions support descriptive analysis, while the facts capture business events and measures.

SCD Type 2 is implemented for

- Customer
- Seller
- Product
- Lead

The Gold job uses row hashes to detect changes and maintains historical versions with surrogate keys and effective date ranges.

Facts resolve dimension versions using point-in-time joins where applicable.

## 4. Data Flow

```mermaid
sequenceDiagram
    participant Source as Source Systems
    participant Bronze as Bronze S3
    participant Silver as Silver Glue Jobs
    participant Gold as Gold Glue Job
    participant Athena as Athena
    participant BI as QuickSight

    Source->>Bronze: Full load, CDC and CSV exports
    Bronze->>Silver: Read new files
    Silver->>Silver: Validate and quarantine rejects
    Silver->>Silver: Merge valid Iceberg records
    Silver->>Gold: Updated Silver tables
    Gold->>Gold: Maintain dimensions and facts
    Gold->>Athena: Gold Iceberg tables
    Athena->>BI: Analytical datasets
```

## 5. Orchestration

AWS Step Functions coordinates the transformation pipeline.

```mermaid
flowchart TD
    EB[EventBridge Scheduler] --> SF[Step Functions]
    SF --> ES[E-commerce Silver]
    SF --> MS[Marketing Silver]
    ES --> JOIN[Both Silver Jobs Succeed]
    MS --> JOIN
    JOIN --> G[Gold Job]
    G --> OK[SNS Success Notification]
    ES -. Failure .-> ERR[SNS Failure Notification]
    MS -. Failure .-> ERR
    G -. Failure .-> ERR
```

The two Silver jobs run in parallel.

The Gold job runs after both Silver jobs succeed.

The state machine provides retries and failure handling. CloudWatch logs and Step Functions execution history support monitoring.

DMS runs continuously, and the marketing Lambda generator runs on a separate schedule.

## 6. Technology Responsibilities

| Service | Responsibility |
|---|---|
| Amazon RDS | PostgreSQL source database |
| AWS DMS | Full load and change data capture |
| AWS Lambda | Generate marketing CSV exports |
| Amazon S3 | Bronze, Silver and Gold storage |
| AWS Glue | PySpark transformations and metadata catalog |
| Apache Iceberg | Transactional table storage and snapshots |
| AWS Step Functions | Pipeline coordination |
| EventBridge Scheduler | Scheduled executions |
| Amazon SNS | Pipeline notifications |
| Amazon CloudWatch | Logs and metrics |
| Amazon Athena | SQL querying and reconciliation |
| Amazon QuickSight | Business dashboards |
| AWS Lake Formation | Data governance |

## 7. Data Quality

Data quality is checked during Silver and Gold processing.

Silver validation covers

- Required fields
- Primary keys
- Data formats
- Numeric ranges
- Date values
- Foreign-key relationships

Gold validation covers

- Unique dimension and fact keys
- SCD Type 2 history consistency
- Foreign-key relationships
- Fact table grain

Rejected Silver records are stored separately with validation reasons for investigation and reprocessing.

## 8. Analytics Consumption

Amazon Athena queries the Gold Iceberg tables.

QuickSight uses Athena datasets to provide two dashboards

- E-Commerce Executive Dashboard
- Marketing Funnel Analytics Dashboard

The dashboards support sales, product, customer, acquisition and conversion analysis.

## 9. Design Decisions

| Decision | Rationale |
|---|---|
| Three medallion layers | Separate raw ingestion, validated data and business models |
| Apache Iceberg | Support MERGE operations and table snapshots |
| DMS CDC | Capture relational changes incrementally |
| Parallel Silver jobs | Process independent source domains concurrently |
| SCD Type 2 | Preserve dimension attribute history |
| Quarantine datasets | Retain rejected records for investigation |
| Star schema | Support reusable analytical queries |

## 10. Current POC Limitations

- Geolocations uses a non-unique ZIP prefix and is best treated as a reference dataset for this POC.
- Gold reads complete relevant Silver tables during processing.
- SCD Type 2 effective dates use Gold processing time.
- Some products without valid categories are quarantined.
- AWS orchestration resources are configured manually.

## 11. Related Documentation

- [Project README](../README.md)
- [Data Model](data-model.md)
- [Orchestration](orchestration.md)