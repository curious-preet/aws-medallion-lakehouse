# Gold Layer Data Model

## 1. Overview

The Gold layer implements a dimensional model for e-commerce and marketing analytics using Apache Iceberg tables.

The model contains seven dimensions and five facts. It supports business reporting, historical analysis and dashboard development through Amazon Athena and QuickSight.

## 2. Dimensional Model

```mermaid
erDiagram
    DIM_CUSTOMER ||--o{ FACT_ORDER : customer_key
    DIM_CUSTOMER ||--o{ FACT_ORDER_ITEM : customer_key
    DIM_CUSTOMER ||--o{ FACT_PAYMENT : customer_key
    DIM_CUSTOMER ||--o{ FACT_DELIVERY : customer_key

    DIM_PRODUCT ||--o{ FACT_ORDER_ITEM : product_key
    DIM_CATEGORY ||--o{ DIM_PRODUCT : category_key
    DIM_CATEGORY ||--o{ FACT_ORDER_ITEM : category_key

    DIM_SELLER ||--o{ FACT_ORDER_ITEM : seller_key
    DIM_SELLER ||--o{ FACT_MARKETING_FUNNEL : seller_key

    DIM_PAYMENT_TYPE ||--o{ FACT_PAYMENT : payment_type_key
    DIM_LEAD ||--o{ FACT_MARKETING_FUNNEL : mql_key

    DIM_DATE ||--o{ FACT_ORDER : date_keys
    DIM_DATE ||--o{ FACT_ORDER_ITEM : order_date_key
    DIM_DATE ||--o{ FACT_PAYMENT : order_date_key
    DIM_DATE ||--o{ FACT_DELIVERY : date_keys
    DIM_DATE ||--o{ FACT_MARKETING_FUNNEL : date_keys
```

The diagram shows logical relationships between facts and dimensions.

## 3. Dimension Tables

| Dimension | Business Key | Surrogate Key | Strategy |
|---|---|---|---|
| `dim_date` | `date_key` | `date_key` | Static calendar |
| `dim_category` | `product_category_name` | `category_key` | Type 1 / lookup |
| `dim_payment_type` | `payment_type` | `payment_type_key` | Type 1 / lookup |
| `dim_customer` | `customer_id` | `customer_key` | SCD Type 2 |
| `dim_seller` | `seller_id` | `seller_key` | SCD Type 2 |
| `dim_product` | `product_id` | `product_key` | SCD Type 2 |
| `dim_lead` | `mql_id` | `mql_key` | SCD Type 2 |

### 3.1 Date Dimension

`dim_date` provides a shared calendar for reporting across all facts.

Key attributes

- `date_key`
- `date`
- `year`
- `quarter`
- `month`
- `is_weekend`

Date keys use the `yyyyMMdd` integer format.

The dimension supports order dates, approval dates, delivery dates, lead dates and conversion dates.

### 3.2 Category Dimension

`dim_category` stores product category descriptions.

Key attributes

- `category_key`
- `product_category_name`
- `product_category_name_english`

It supports category-level revenue and product performance analysis.

### 3.3 Payment Type Dimension

`dim_payment_type` contains payment method descriptions.

Examples include

- Credit card
- Debit card
- Voucher
- Boleto

It supports payment distribution and payment behavior analysis.

### 3.4 Customer Dimension

`dim_customer` maintains customer attributes with SCD Type 2 history.

Tracked attributes

- `customer_zip_code_prefix`
- `customer_city`
- `customer_state`

The dimension supports customer segmentation and geographic sales analysis.

### 3.5 Seller Dimension

`dim_seller` maintains seller attributes with SCD Type 2 history.

Tracked attributes

- `seller_zip_code_prefix`
- `seller_city`
- `seller_state`

The dimension supports seller-level performance analysis.

### 3.6 Product Dimension

`dim_product` maintains product attributes with SCD Type 2 history.

Tracked attributes include

- Product category
- Category key
- Product name length
- Product description length
- Product photo count
- Product weight
- Product dimensions

The dimension supports product performance and historical category analysis.

### 3.7 Lead Dimension

`dim_lead` maintains marketing lead attributes with SCD Type 2 history.

Tracked attributes include

- Lead origin
- Landing page ID
- First contact date
- Lead type
- Lead behavior profile
- Business segment
- Business type
- Declared product catalog size
- Declared monthly revenue

The dimension supports acquisition-channel and lead conversion analysis.

## 4. Fact Tables

| Fact | Grain | Main Purpose |
|---|---|---|
| `fact_order` | One row per order | Order performance |
| `fact_order_item` | One row per order item | Product revenue analysis |
| `fact_payment` | One row per order payment | Payment analysis |
| `fact_delivery` | One row per order | Delivery performance |
| `fact_marketing_funnel` | One row per lead | Marketing conversion analysis |

### 4.1 Order Fact

`fact_order` contains order-level measures and aggregated item and payment information.

Key measures

- Item count
- Unique product count
- Unique seller count
- Total item value
- Total freight value
- Total order item value
- Total payment value
- Total installments

Typical analyses

- Order trends
- Average order value
- Order status distribution
- Revenue over time

### 4.2 Order Item Fact

`fact_order_item` captures individual items within orders.

Grain

- `order_id`
- `order_item_id`

Key measures

- Item revenue
- Freight value
- Item total value

Associated dimensions

- Customer
- Seller
- Product
- Category
- Date

This is the primary fact for product and category revenue reporting.

### 4.3 Payment Fact

`fact_payment` captures individual payments associated with an order.

Grain

- `order_id`
- `payment_sequential`

Key measures

- Payment value
- Number of installments

Typical analyses

- Payment method distribution
- Payment value by method
- Installment behavior

### 4.4 Delivery Fact

`fact_delivery` captures order fulfillment and delivery performance.

Key measures and indicators

- Actual delivery days
- Order approval to carrier days
- Carrier to customer days
- Delivery delay days
- `is_delivered`
- `is_late`
- `is_within_sla`

Typical analyses

- On-time delivery rate
- Average delivery duration
- Delivery delay distribution

On-time delivery rates should consider `is_delivered` together with `is_within_sla` to exclude undelivered orders from the delivered-order denominator.

### 4.5 Marketing Funnel Fact

`fact_marketing_funnel` captures lead progression and conversion outcomes.

Grain

- `mql_id`

Key measures and indicators

- `is_converted`
- `days_to_conversion`
- Declared monthly revenue
- Lead date
- Won date

Typical analyses

- Marketing qualified leads
- Deals won
- Conversion rate
- Lead acquisition by origin
- Time to conversion

The fact uses an accumulating snapshot approach and points to the current lead dimension version.

## 5. SCD Type 2 Design

The Gold Glue job maintains attribute history for four dimensions.

- `dim_customer`
- `dim_seller`
- `dim_product`
- `dim_lead`

### 5.1 History Columns

| Column | Purpose |
|---|---|
| Surrogate key | Identifies a specific dimension version |
| Business key | Identifies the source entity |
| `effective_from` | Start of the version's validity |
| `effective_to` | Exclusive end of the version's validity |
| `is_current` | Identifies the current version |
| `row_hash` | Detects changes in tracked attributes |

### 5.2 Example

Consider a product whose category changes.

| product_key | product_id | category | effective_from | effective_to | is_current |
|---|---|---|---|---|---|
| 101 | P001 | Perfumaria | 1900-01-01 | 2026-10-14 | false |
| 102 | P001 | Beleza Saude | 2026-10-14 | 9999-12-31 | true |

The original version remains available for historical reporting.

The new version receives a new surrogate key.

### 5.3 Change Detection

The SCD Type 2 process follows these steps.

1. Read the latest Silver records.
2. Calculate a SHA-256 hash over tracked attributes.
3. Compare the hash with the current Gold dimension version.
4. Insert a new member when the business key is new.
5. Close the current version and insert a new version when the hash changes.
6. Leave unchanged members untouched.
7. Validate dimension history.

```mermaid
flowchart TD
    A[Silver Record] --> B[Calculate Row Hash]
    B --> C{Business Key Exists?}
    C -->|No| D[Insert First Version]
    C -->|Yes| E{Hash Changed?}
    E -->|No| F[No Change]
    E -->|Yes| G[Close Current Version]
    G --> H[Insert New Version]
```

The close and insert operations for a changed dimension member are staged in one Iceberg MERGE.

### 5.4 Effective Dates

The POC uses Gold processing time for detected changes.

New members start with an effective date of `1900-01-01`, and open versions use `9999-12-31` as the end date.

Source changes may occur before Gold processes them. Capturing source change timestamps would allow a future implementation to represent source-effective history more precisely.

## 6. Point-in-Time Fact Joins

Where applicable, facts resolve dimension versions using the event timestamp.

The validity condition is

```sql
fact.event_timestamp >= dimension.effective_from
AND fact.event_timestamp < dimension.effective_to
```

For order-related facts, the order purchase timestamp is used for applicable dimension lookups.

For marketing, the lead uses its current version and the seller lookup uses the won date when available.

This approach keeps historical facts associated with the dimension version valid under the POC's recorded timeline.

## 7. Surrogate Key Management

Surrogate keys identify dimension members or individual historical versions.

The Gold job preserves existing keys and allocates new keys for new members and SCD Type 2 versions.

Business keys remain available for source reconciliation and entity-level analysis.

The POC's key allocation assumes a single Gold writer. Concurrent Gold executions would require a coordinated key allocation strategy.

## 8. Data Integrity Checks

The Gold job validates the dimensional model before completing processing.

Checks include

- Unique surrogate keys
- Non-null mandatory keys
- One current version per SCD Type 2 business key
- Consistent current flags and validity end dates
- Contiguous dimension version windows
- Unique fact grain keys
- Referential integrity for non-null foreign keys

Unmatched dimension references can remain null in this POC. A future design could introduce an unknown dimension member where business requirements call for one.

## 9. Example Analytical Query

The following Athena query calculates revenue by product category using the dimension version referenced by each order item.

```sql
SELECT
    c.product_category_name_english AS category,
    SUM(f.item_revenue) AS revenue
FROM ecommerce_gold.fact_order_item f
JOIN ecommerce_gold.dim_product p
    ON f.product_key = p.product_key
JOIN ecommerce_gold.dim_category c
    ON p.category_key = c.category_key
GROUP BY 1
ORDER BY revenue DESC;
```

The query uses the Gold database name from the POC. Adapt it to the database name in your environment.

## 10. POC Results

The documented clean reprocessing run produced the following fact counts.

| Table | Rows |
|---|---:|
| `fact_order` | 99,475 |
| `fact_order_item` | 111,059 |
| `fact_payment` | 103,920 |
| `fact_delivery` | 99,475 |
| `fact_marketing_funnel` | 67,540 |

These counts reflect the POC dataset after validation and quarantine.

## 11. Related Documentation

- [Architecture](architecture.md)
- [Orchestration](orchestration.md)
- [Project README](../README.md)