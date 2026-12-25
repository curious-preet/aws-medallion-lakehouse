# Data Quality Framework

## 1. Overview

The AWS Medallion Lakehouse implements data quality checks across the Silver and Gold layers to improve data reliability and analytical consistency.

The framework uses configurable validation rules, referential integrity checks, rejected-record quarantine and reconciliation.

## 2. Data Quality Architecture

```mermaid
flowchart TD
    A[Bronze Source Data] --> B[Read Source Records]
    B --> C[Schema and Field Validation]
    C --> D[Business Rule Validation]
    D --> E[Referential Integrity Checks]
    E --> F{Valid Record?}

    F -->|Yes| G[Standardize and Transform]
    G --> H[Silver Iceberg MERGE]

    F -->|No| I[Quarantine Dataset]
    I --> J[Record Validation Reasons]

    H --> K[Reconciliation]
    J --> K

    H --> L[Gold Dimensional Model]
    L --> M[Fact and Dimension Validation]
```

## 3. Validation by Layer

| Layer | Validation Responsibility |
|---|---|
| Bronze | Source profiling, row counts and schema inspection |
| Silver | Required fields, formats, ranges, date checks and foreign keys |
| Gold | Unique keys, dimension history and referential integrity |

## 4. Silver Validation Framework

The e-commerce Silver Glue job uses configuration-driven validation rules.

Each source table defines its primary keys, required columns, date columns, format checks, range checks and foreign-key relationships.

### 4.1 Validation Rules

| Rule | Purpose | Example |
|---|---|---|
| `PK_NULL` | Reject missing primary keys | Null `customer_id` |
| `REQUIRED_NULL` | Reject missing mandatory fields | Missing order status |
| `FUTURE_DATE` | Detect dates in the future | Purchase timestamp beyond the current time |
| `INVALID_FORMAT` | Validate expected formats | Invalid two-letter state code |
| `OUT_OF_RANGE` | Validate numeric boundaries | Negative payment value |
| `FK_MISSING` | Validate parent references | Order references an unknown customer |

The e-commerce duplicate-key rule was disabled in the final POC because some source datasets contain legitimate repeated values in the configured key.

### 4.2 Example Validation Rules

| Table | Validation Examples |
|---|---|
| `customers` | Required customer ID, state format and ZIP prefix range |
| `orders` | Valid order status, customer reference and date checks |
| `order_items` | Valid price, freight value and product references |
| `order_payments` | Valid payment type, payment value and order reference |
| `products` | Required category and valid category translation |
| `sellers` | Required seller ID and geographic field validation |

## 5. Referential Integrity

The Silver layer validates relationships between dependent tables.

Parent tables are processed before their children so that foreign-key checks can reference validated Silver data.

```mermaid
flowchart TD
    C[Customers] --> O[Orders]
    O --> I[Order Items]
    O --> P[Order Payments]
    PR[Products] --> I
    S[Sellers] --> I
    CT[Category Translation] --> PR
```

Examples of relationships checked

| Child Table | Parent Table | Reference |
|---|---|---|
| `orders` | `customers` | `customer_id` |
| `order_items` | `orders` | `order_id` |
| `order_items` | `products` | `product_id` |
| `order_items` | `sellers` | `seller_id` |
| `order_payments` | `orders` | `order_id` |
| `products` | `product_category_name_translation` | `product_category_name` |

Records with missing required parent references are routed to quarantine.

## 6. Marketing Data Validation

The marketing Silver job validates two datasets.

- `marketing_qualified_leads`
- `closed_deals`

### 6.1 Lead Validation

The job checks

- Non-null and non-empty `mql_id`
- Duplicate lead IDs within the processing batch
- Required first contact date
- Required landing page ID
- Valid lead origin
- First contact dates that are not in the future

### 6.2 Closed Deal Validation

The job checks

- Non-null and non-empty `seller_id`
- Duplicate seller IDs within the processing batch
- Required deal attributes
- Valid won date
- Non-negative declared monthly revenue
- Non-negative declared product catalog size
- Valid business type
- Existing `mql_id` in the Silver leads table

### 6.3 Duplicate Handling

The POC rejects all copies of a duplicate identifier within a marketing processing batch.

Because multiple files can be processed together, repeated identifiers across files can also be quarantined.

This behavior is important when interpreting source-to-Silver row-count differences.

## 7. Quarantine Mechanism

Invalid records are written to separate Parquet datasets in Amazon S3.

The quarantine output retains rejected data and validation reasons so that issues can be investigated.

| Metadata | Purpose |
|---|---|
| `_error_reason` | E-commerce validation failure reasons |
| `_error_date` | Date the e-commerce error was recorded |
| `_table_name` | Source table associated with the error |
| `error_reason` | Marketing validation failure reason |

### Example Rejected Record

The following example uses synthetic values.

| customer_id | customer_state | _error_reason |
|---|---|---|
| C001 | SP | None |
| C002 | INVALID | R5:INVALID_FORMAT:customer_state |

The invalid record is quarantined while the valid record can proceed to Silver.

### Quarantine Benefits

- Preserves rejected records for investigation.
- Provides reasons for validation failures.
- Supports correction and controlled reprocessing.
- Keeps invalid records out of curated datasets.

## 8. Reconciliation

Reconciliation compares input records with the outputs of validation.

For a validation stage, the expected relationship is

```text
Input Records = Valid Records + Rejected Records
```

The e-commerce job calculates reconciliation counts and logs differences.

In the current POC, a reconciliation mismatch is logged. A future improvement is to fail the job when an unexpected mismatch occurs.

### Layer-Level Checks

| Check | Purpose |
|---|---|
| Source versus Bronze | Confirm expected ingestion volumes |
| Bronze versus Silver | Explain differences caused by CDC and rejected records |
| Silver versus Gold | Check fact counts and business keys |
| Dimension uniqueness | Detect duplicate surrogate keys |
| SCD Type 2 history | Check current versions and validity windows |
| Fact foreign keys | Verify non-null references exist in dimensions |

Bronze CDC row counts may include multiple changes for the same business key. Reconciliation should account for those changes when comparing Bronze with current-state Silver tables.

## 9. Gold Validation

The Gold job validates the dimensional model before completing processing.

### 9.1 Key Validation

- Dimension surrogate keys must be unique and non-null.
- Fact grain keys must be unique and non-null.
- Each SCD Type 2 business key must have one current version.

### 9.2 SCD Type 2 Validation

The job checks

- Exactly one current version per business key.
- Consistency between `is_current` and `effective_to`.
- Contiguous validity windows across versions.
- Unique surrogate keys.

### 9.3 Foreign-Key Validation

The Gold job checks whether non-null fact foreign keys exist in the corresponding dimension.

The POC permits null dimension references where no matching dimension version is available.

## 10. Issues Identified During Testing

### 10.1 Orders Missing After Validation

**Issue**

2,983 orders were initially missing from both the clean and rejected outputs.

**Root Cause**

A future-date comparison returned a null result when optional date fields were null.

**Resolution**

The validation logic was updated to handle null dates explicitly and use null-safe error flags.

Reconciliation logging was added to detect unexpected differences.

### 10.2 Geolocation Records Incorrectly Rejected

**Issue**

The initial duplicate-key rule rejected most geolocation records.

**Root Cause**

Multiple geolocation records shared the same ZIP prefix.

**Resolution**

The duplicate-key rule was disabled for the e-commerce Silver job.

After reprocessing, the Silver geolocation dataset contained 1,000,163 rows.

Geolocations remains a reference dataset in this POC. Incremental updates would require a suitable stable record key or a controlled refresh strategy.

### 10.3 Product Category Validation

**Issue**

623 products were rejected during Silver validation.

**Root Cause**

610 products had no category and 13 had a category without a valid translation.

**Outcome**

1,627 associated order items were also rejected through the product foreign-key check.

The POC retained this behavior and documented its impact on reporting.

### 10.4 Marketing Duplicate Records

**Issue**

Silver contained fewer marketing leads than the total number of input CSV rows.

**Root Cause**

Repeated lead IDs within the processing batch were rejected by the duplicate validation rule.

Closed deals referencing rejected leads also failed referential integrity checks.

**Outcome**

The final Silver datasets contained

- 67,540 marketing qualified leads
- 7,292 closed deals

## 11. POC Validation Results

The following counts were recorded after the documented clean reprocessing run.

| Silver Table | Row Count |
|---|---:|
| `customers` | 99,445 |
| `orders` | 99,475 |
| `order_items` | 111,059 |
| `order_payments` | 103,920 |
| `products` | 33,328 |
| `sellers` | 3,095 |
| `geolocations` | 1,000,163 |
| `marketing_qualified_leads` | 67,540 |
| `closed_deals` | 7,292 |

### Gold Fact Reconciliation

| Gold Fact | Row Count |
|---|---:|
| `fact_order` | 99,475 |
| `fact_order_item` | 111,059 |
| `fact_payment` | 103,920 |
| `fact_delivery` | 99,475 |
| `fact_marketing_funnel` | 67,540 |

These counts reflect the POC dataset after validation and quarantine.

## 12. Example Athena Validation Queries

### Check Duplicate Current Customer Versions

```sql
SELECT
    customer_id,
    COUNT(*) AS current_versions
FROM ecommerce_gold.dim_customer
WHERE is_current = true
GROUP BY customer_id
HAVING COUNT(*) > 1;
```

Expected result

No rows returned.

### Check Null Dimension Keys in Order Items

```sql
SELECT COUNT(*) AS null_key_count
FROM ecommerce_gold.fact_order_item
WHERE customer_key IS NULL
   OR product_key IS NULL
   OR seller_key IS NULL;
```

The documented clean POC run returned zero.

### Inspect Product History

```sql
SELECT
    product_key,
    product_id,
    product_category_name,
    effective_from,
    effective_to,
    is_current
FROM ecommerce_gold.dim_product
WHERE product_id = 'example_product_id'
ORDER BY effective_from;
```

Replace `example_product_id` with the product ID being investigated.

### Check Gold Fact Row Counts

```sql
SELECT 'fact_order' AS table_name, COUNT(*) AS row_count
FROM ecommerce_gold.fact_order

UNION ALL

SELECT 'fact_order_item', COUNT(*)
FROM ecommerce_gold.fact_order_item

UNION ALL

SELECT 'fact_payment', COUNT(*)
FROM ecommerce_gold.fact_payment

UNION ALL

SELECT 'fact_delivery', COUNT(*)
FROM ecommerce_gold.fact_delivery

UNION ALL

SELECT 'fact_marketing_funnel', COUNT(*)
FROM ecommerce_gold.fact_marketing_funnel;
```

## 13. Reprocessing Corrected Data

When a validation issue is identified

1. Investigate the rejected records and their error reasons.
2. Correct the source data or validation logic as appropriate.
3. Determine which source files and checkpoints are affected.
4. Reprocess the affected Silver datasets.
5. Run Gold processing after Silver succeeds.
6. Reconcile the resulting counts and relationships.
7. Review the Athena query results.

Reprocessing should account for Glue bookmarks and existing checkpoints to avoid unintended duplicate processing.

## 14. Known Limitations and Future Improvements

| Current Limitation | Potential Improvement |
|---|---|
| Silver reconciliation logs mismatches | Fail on unexpected reconciliation differences |
| Geolocation ZIP prefixes are non-unique | Use a controlled refresh or stable source identifier |
| Some products have missing categories | Introduce an unknown category where appropriate |
| Marketing duplicate handling depends on batch contents | Define deterministic deduplication across exports |
| Gold permits some null dimension keys | Introduce unknown dimension members where required |
| SCD Type 2 uses Gold processing time | Capture source-effective timestamps |

## 15. Related Documentation

- [Project README](../README.md)
- [Architecture](architecture.md)
- [Gold Data Model](data-model.md)
- [Pipeline Orchestration](orchestration.md)