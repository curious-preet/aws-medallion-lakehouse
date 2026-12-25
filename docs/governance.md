# Data Governance

## 1. Overview

Data governance was incorporated into the AWS Medallion Lakehouse from the beginning of the POC.

The governance approach focuses on centralized metadata management, data traceability, consistent naming standards, data quality and lifecycle management.

AWS Glue Data Catalog, Amazon S3, Apache Iceberg and AWS Lake Formation are the primary services supporting the governance model.

## 2. Governance Approach

The POC follows five core governance principles.

### 2.1 Centralized Metadata

AWS Glue Data Catalog serves as the central metadata repository for all three medallion layers.

| Layer | Metadata Source | Table Format |
|---|---|---|
| Bronze | AWS Glue crawlers | Parquet and CSV |
| Silver | AWS Glue Data Catalog | Apache Iceberg |
| Gold | AWS Glue Data Catalog | Apache Iceberg |

Centralized metadata supports

- Consistent table definitions
- Schema discovery
- Dataset organization
- Amazon Athena queries
- Integration with analytical services

### 2.2 Zone Separation

Each medallion layer uses a dedicated Amazon S3 storage zone.

| Zone | Purpose |
|---|---|
| Bronze | Raw source records and CDC events |
| Silver | Validated and standardized datasets |
| Gold | Business-ready dimensional models |

Separating the zones provides clear boundaries between ingestion, transformation and analytical consumption.

Each zone can follow its own lifecycle requirements.

### 2.3 Auditable Data Quality

The Silver jobs retain rejected records in dedicated error datasets.

The error datasets include validation reasons and, where applicable, the date of rejection.

This supports investigation, reconciliation and controlled reprocessing.

Examples of validation failures include

- Missing required fields
- Invalid data formats
- Out-of-range values
- Future dates
- Missing parent references
- Duplicate identifiers in applicable marketing batches

### 2.4 Data Traceability

The e-commerce Silver job records processing metadata alongside validated records.

| Metadata Column | Purpose |
|---|---|
| `_source_file` | Identifies the source file |
| `_run_ts` | Records the processing timestamp |
| `_ingestion_date` | Records the ingestion date |

Gold SCD Type 2 dimensions maintain version metadata.

| Column | Purpose |
|---|---|
| `effective_from` | Start of the dimension version |
| `effective_to` | Exclusive end of the dimension version |
| `is_current` | Identifies the current version |
| `row_hash` | Detects changes in tracked attributes |

These fields support investigation of processing history and dimension changes.

Complete column-level lineage from Gold back to individual source files would require additional lineage metadata.

### 2.5 Naming Standards

Consistent naming helps identify datasets, jobs and storage locations.

The POC follows descriptive names based on the layer, source domain and processing purpose.

| Resource | Naming Pattern | Example |
|---|---|---|
| Glue database | Layer or domain name | `silver` |
| Gold database | Domain and layer | `ecommerce_gold` |
| Silver job | Source and layer | `silver_ecommerce` |
| Gold job | Model and layer | `gold_dimensional_model` |
| Dimension | `dim_<entity>` | `dim_product` |
| Fact | `fact_<business_event>` | `fact_order_item` |
| Error metadata | Leading underscore | `_error_reason` |

Repository filenames use lowercase letters and underscores for Python modules.

## 3. Governance Architecture

```mermaid
flowchart TD
    A[Source Systems] --> B[Bronze Zone]
    B --> C[Silver Zone]
    C --> D[Gold Zone]
    D --> E[Amazon Athena]
    E --> F[Amazon QuickSight]

    G[AWS Glue Data Catalog] -. Metadata .-> B
    G -. Metadata .-> C
    G -. Metadata .-> D

    H[Data Quality Rules] -. Validation .-> C
    H -. Validation .-> D

    C --> I[Quarantine Datasets]
    J[Iceberg Metadata] -. Snapshots .-> C
    J -. Snapshots .-> D
```

## 4. AWS Lake Formation

AWS Lake Formation was included in the POC governance design alongside the Glue Data Catalog.

The implementation covered the three medallion zones and supported governed analytical consumption through Athena.

The documented POC included data-access validation for engineering, analytical and business reporting use cases.

## 5. Data Layer Responsibilities

| Layer | Governance Responsibility |
|---|---|
| Bronze | Preserve raw records and ingestion history |
| Silver | Standardize data and retain validation outcomes |
| Gold | Maintain consistent business models and historical dimensions |
| Analytics | Present curated measures through reporting datasets |

## 6. Data Ownership and Stewardship

The following represents a proposed operating model for maintaining the lakehouse.

| Responsibility | Suggested Owner |
|---|---|
| Source data definitions | Source system owner |
| Ingestion pipelines | Data engineering team |
| Silver validation rules | Data engineering team |
| Gold dimensional model | Data engineering and analytics teams |
| Business metric definitions | Business stakeholders |
| Dashboard interpretation | Analytics team |
| Data quality investigation | Data engineering and data stewards |

Clear ownership helps resolve discrepancies and manage changes to dataset definitions.

## 7. Data Lineage

### 7.1 E-commerce Lineage

```mermaid
flowchart LR
    A[PostgreSQL] --> B[AWS DMS]
    B --> C[Bronze Parquet]
    C --> D[E-commerce Silver Job]
    D --> E[Silver Iceberg]
    E --> F[Gold Job]
    F --> G[Gold Facts and Dimensions]
    G --> H[Athena]
    H --> I[QuickSight]
```

### 7.2 Marketing Lineage

```mermaid
flowchart LR
    A[Marketing Source Data] --> B[Lambda Generator]
    B --> C[Bronze CSV]
    C --> D[Marketing Silver Job]
    D --> E[Silver Iceberg]
    E --> F[Gold Job]
    F --> G[Marketing Funnel Fact]
    G --> H[Athena]
    H --> I[QuickSight]
```

### 7.3 Example Table Lineage

| Source Entity | Silver Table | Gold Output |
|---|---|---|
| Customers | `customers` | `dim_customer` |
| Sellers | `sellers` | `dim_seller` |
| Products | `products` | `dim_product` |
| Orders | `orders` | `fact_order` |
| Order Items | `order_items` | `fact_order_item` |
| Order Payments | `order_payments` | `fact_payment` |
| Marketing Leads | `marketing_qualified_leads` | `dim_lead` |
| Leads and Closed Deals | Marketing Silver tables | `fact_marketing_funnel` |

Gold facts may combine multiple Silver datasets to produce business-ready measures.

## 8. Data Quality Governance

| Layer | Quality Controls |
|---|---|
| Bronze | Source profiling and ingestion checks |
| Silver | Required fields, formats, ranges and foreign keys |
| Gold | Unique keys, SCD history and referential integrity |
| Analytics | Reconciliation of dashboard metrics |

### Validation and Quarantine

```mermaid
flowchart TD
    A[Source Record] --> B[Validation Rules]
    B --> C{Valid Record?}
    C -->|Yes| D[Silver Iceberg Table]
    C -->|No| E[Quarantine Dataset]
    E --> F[Investigate Validation Reason]
    F --> G[Correct Source or Rule]
    G --> H[Controlled Reprocessing]
    H --> B
```

Rejected records remain available for investigation through the error datasets.

See [Data Quality Framework](data-quality.md) for validation rules and documented POC findings.

## 9. Historical Data Management

The Gold layer implements SCD Type 2 for four dimensions.

- `dim_customer`
- `dim_seller`
- `dim_product`
- `dim_lead`

The Gold job detects changes using hashes of tracked attributes.

When a change is detected, the current version is closed and a new version is inserted.

The POC uses Gold processing time as the effective timestamp for detected changes.

Apache Iceberg snapshots provide table-level history, while SCD Type 2 columns represent business dimension versions.

## 10. Data Lifecycle

| Dataset | Lifecycle Consideration |
|---|---|
| Bronze | Preserve source records for traceability and replay |
| Silver | Maintain validated current-state datasets |
| Quarantine | Retain rejected records and validation reasons |
| Gold dimensions | Preserve required dimension versions |
| Gold facts | Synchronize with validated Silver data |
| Iceberg snapshots | Support table history and maintenance |

Retention periods depend on business requirements and the intended operating environment.

## 11. Operational Traceability

The pipeline supports investigation through

- AWS Glue job execution logs
- Source file metadata
- Processing timestamps
- Validation error reasons
- Silver checkpoints
- Gold snapshot checkpoints
- Step Functions execution history
- Pipeline outcome notifications

These records help explain processing differences between layers.

## 12. POC Validation Results

The documented POC demonstrated

- Silver validation and rejected-record quarantine
- Gold dimension and fact integrity checks
- SCD Type 2 history for a changed product
- Restricted BI access validation through Athena
- Two published QuickSight dashboards
- Layer reconciliation after corrected data was reprocessed

## 13. Future Improvements

Potential improvements include

- Formal dataset ownership documentation
- Automated data quality reporting
- Column-level lineage documentation
- Defined retention periods
- Automated reconciliation thresholds
- Consistent business metric definitions
- Scheduled Iceberg table maintenance

## 14. Related Documentation

- [Project README](../README.md)
- [Architecture](architecture.md)
- [Gold Data Model](data-model.md)
- [Data Quality](data-quality.md)
- [Pipeline Orchestration](orchestration.md)
- [Operations Runbook](operations-runbook.md)