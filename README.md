# AWS Medallion Lakehouse

An end-to-end AWS Lakehouse proof of concept for e-commerce and marketing analytics, built using Medallion Architecture, Apache Iceberg, AWS Glue and PySpark.

The project demonstrates database change data capture (CDC), incremental ETL, data quality validation, dimensional modelling, SCD Type 2 and business intelligence on AWS.

## Project Overview

This project implements a scalable lakehouse architecture that transforms raw e-commerce and marketing data into analytics-ready datasets.

The solution follows three medallion layers on Amazon S3.

| Layer | Purpose | Technology |
|---|---|---|
| Bronze | Raw data ingestion and CDC capture | Amazon S3, AWS DMS, Lambda |
| Silver | Data cleansing, validation and incremental processing | AWS Glue, PySpark, Apache Iceberg |
| Gold | Dimensional modelling and business-ready datasets | Apache Iceberg, AWS Glue, SCD Type 2 |

## Architecture

```mermaid
flowchart TD
    A[Amazon RDS PostgreSQL] --> B[AWS DMS]
    C[Marketing Data Generator] --> D[AWS Lambda]

    B --> E[Bronze - Amazon S3]
    D --> E

    E --> F[E-commerce Silver Glue Job]
    E --> G[Marketing Silver Glue Job]

    F --> H[Silver - Iceberg Tables]
    G --> H

    H --> I[Gold Glue Job]
    I --> J[Gold - Star Schema]

    J --> K[Amazon Athena]
    K --> L[Amazon QuickSight]

    M[EventBridge Scheduler] --> N[AWS Step Functions]
    N -.-> F
    N -.-> G
    N -.-> I
    N --> O[Amazon SNS]

    P[AWS Glue Data Catalog] -.-> E
    P -.-> H
    P -.-> J
```

## Key Features

- **Change Data Capture**  
  AWS DMS performs initial full loads and captures inserts, updates and deletes from PostgreSQL.

- **Incremental ETL**  
  PySpark Glue jobs process new source files using checkpoints and Glue job bookmarks.

- **Apache Iceberg**  
  Silver and Gold tables use Iceberg for transactional writes, MERGE operations and snapshot tracking.

- **Data Quality**  
  Configurable validation rules, foreign-key checks, rejected-record quarantine and reconciliation.

- **Dimensional Modelling**  
  Seven dimensions and five facts support reusable analytical queries.

- **SCD Type 2**  
  Historical changes are maintained for customer, seller, product and lead dimensions.

- **Pipeline Orchestration**  
  Step Functions coordinates parallel Silver jobs and sequential Gold processing.

- **Business Intelligence**  
  Athena and QuickSight support e-commerce performance and marketing funnel analytics.

- **Data Governance**  
  AWS Lake Formation provides governed access to lakehouse datasets.

## Technology Stack

| Technology | Role |
|---|---|
| Amazon S3 | Lakehouse storage |
| Amazon RDS for PostgreSQL | Relational source system |
| AWS DMS | Full load and CDC |
| AWS Lambda | Marketing data generation |
| AWS Glue | PySpark ETL and cataloguing |
| Apache Iceberg | Transactional table format |
| AWS Step Functions | Pipeline orchestration |
| Amazon EventBridge Scheduler | Scheduled execution |
| Amazon SNS | Pipeline notifications |
| Amazon Athena | SQL analytics and reconciliation |
| Amazon QuickSight | Business intelligence dashboards |
| AWS Lake Formation | Data governance |
| Amazon CloudWatch | Logging and monitoring |
| GitHub | Version control |

## Data Sources

The project uses public Olist datasets from Kaggle.

- Brazilian E-Commerce Public Dataset by Olist
- Marketing Funnel by Olist

The e-commerce dataset is loaded into PostgreSQL and replicated to S3 using AWS DMS.

The marketing dataset supports a file-based ingestion pattern using generated CSV exports.

### Source Entities

| E-commerce | Marketing |
|---|---|
| Customers | Marketing Qualified Leads |
| Orders | Closed Deals |
| Order Items | |
| Order Payments | |
| Products | |
| Sellers | |
| Geolocations | |
| Product Category Translation | |

## Silver Layer

Two AWS Glue PySpark jobs process Bronze data.

### E-commerce Silver

- Reads incremental DMS Parquet files.
- Processes CDC operations.
- Validates required fields, formats, ranges and dates.
- Checks foreign-key relationships.
- Quarantines rejected records.
- Merges validated data into Iceberg tables.
- Maintains processing checkpoints.

### Marketing Silver

- Reads incremental CSV files using Glue job bookmarks.
- Standardizes data types and text fields.
- Validates leads and closed deals.
- Detects duplicate identifiers.
- Checks lead-to-deal relationships.
- Writes validated records to Iceberg tables.

## Gold Layer

The Gold layer implements a dimensional model for analytics.

### Dimensions

| Dimension | Strategy |
|---|---|
| `dim_date` | Static |
| `dim_category` | SCD Type 1 |
| `dim_payment_type` | SCD Type 1 |
| `dim_customer` | SCD Type 2 |
| `dim_seller` | SCD Type 2 |
| `dim_product` | SCD Type 2 |
| `dim_lead` | SCD Type 2 |

### Facts

| Fact | Grain |
|---|---|
| `fact_order` | One row per order |
| `fact_order_item` | One row per order item |
| `fact_payment` | One row per order payment |
| `fact_delivery` | One row per order |
| `fact_marketing_funnel` | One row per marketing lead |

### SCD Type 2 Implementation

The SCD Type 2 engine tracks changes to selected dimension attributes using row hashes.

Each historical version contains

- A surrogate key
- A business key
- `effective_from`
- `effective_to`
- `is_current`
- `row_hash`

When a tracked attribute changes, the existing version is closed and a new version is inserted through an Iceberg MERGE.

Facts use point-in-time dimension lookups where applicable.

The POC uses Gold processing time as the effective timestamp for detected changes.

## Pipeline Orchestration

AWS Step Functions coordinates the pipeline.

1. EventBridge Scheduler triggers the state machine.
2. E-commerce and marketing Silver jobs run in parallel.
3. The Gold job runs after both Silver jobs succeed.
4. SNS publishes success or failure notifications.
5. CloudWatch and Step Functions execution history support operational monitoring.

DMS runs continuously to capture source changes. The marketing Lambda generator runs separately before the scheduled pipeline.

## Business Intelligence

Two QuickSight dashboards were published using Gold-layer datasets through Athena.

### E-Commerce Executive Dashboard

- Sales performance
- Product and category revenue
- Customer insights and RFM segmentation
- Revenue by state
- Monthly sales trends

### Marketing Funnel Analytics Dashboard

- Marketing qualified leads
- Deals won
- Lead conversion rate
- Revenue trends
- Lead acquisition channels
- Conversion analysis

## Data Quality and Validation

The pipeline incorporates

- Required-field validation
- Data type standardization
- Format and range checks
- Future-date validation
- Foreign-key validation
- Duplicate detection where applicable
- Rejected-record quarantine
- SCD Type 2 history validation
- Layer-to-layer reconciliation

## POC Results

The following results were recorded during POC testing.

| Metric | Result |
|---|---|
| E-commerce source tables | 8 |
| Silver tables | 10 |
| Gold dimensions | 7 |
| Gold facts | 5 |
| Glue ETL jobs | 3 |
| Published QuickSight dashboards | 2 |
| Example full pipeline runtime | 10 min 46 sec |
| Gold order records | 99,475 |
| Gold order item records | 111,059 |
| Gold marketing funnel records | 67,540 |

Results reflect the tested POC dataset and execution environment.

## Repository Structure

```text
aws-medallion-lakehouse/
├── README.md
├── .gitignore
├── glue_jobs/
│   ├── silver_ecommerce.py
│   ├── silver_marketing.py
│   └── gold_dimensional_model.py
├── sql/
│   ├── analytics/
│   └── validation/
├── docs/
│   ├── architecture.md
│   ├── data-model.md
│   ├── orchestration.md
│   └── images/
└── tests/
```

## Getting Started

The Glue scripts are intended to run in an AWS Glue environment with Apache Iceberg support.

### Prerequisites

- AWS Glue with PySpark and Iceberg support
- Amazon S3
- AWS Glue Data Catalog
- PostgreSQL source database
- AWS DMS for CDC ingestion
- Amazon Athena

### Execution Order

1. Prepare the PostgreSQL source and marketing CSV datasets.
2. Land source data in the Bronze layer.
3. Run `silver_ecommerce.py`.
4. Run `silver_marketing.py`.
5. Run `gold_dimensional_model.py` after both Silver jobs succeed.
6. Query Gold tables using Athena.

The scripts contain environment-specific configuration that must be adapted to the target AWS environment before execution.

## Documentation

- [Architecture](docs/architecture.md)
- [Data Model](docs/data-model.md)
- [Orchestration](docs/orchestration.md)

## Known Limitations

- SCD Type 2 effective dates currently use Gold processing time.
- Geolocation ZIP prefixes are not unique.
- Some product records without valid categories are quarantined.
- Gold reads complete Silver tables when processing changes.
- The POC uses manually configured AWS orchestration resources.

## Future Improvements

- Parameterize environment-specific Glue job settings.
- Improve CDC event ordering for multiple changes to the same key.
- Improve incremental Gold processing.
- Add automated unit and integration tests.
- Introduce Iceberg table maintenance procedures.
- Add further deployment automation.

## Dataset Attribution

This project uses the public Olist e-commerce and marketing datasets available on Kaggle.

Refer to the original dataset pages for attribution and usage terms.

## Project Status

**Completed POC**

The ingestion, transformation, dimensional modelling, orchestration, governance validation and QuickSight dashboard components have been implemented and tested.