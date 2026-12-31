# Amazon QuickSight Dashboards

## 1. Overview

The AWS Medallion Lakehouse supports business intelligence through Amazon QuickSight.

Two dashboards were developed using custom Amazon Athena queries over Gold-layer Apache Iceberg tables.

- E-Commerce Executive Dashboard
- Marketing Funnel Analytics Dashboard

The exported dashboard reports are included in this repository.

## 2. Analytics Architecture

```mermaid
flowchart LR
    A[Gold Iceberg Tables] --> B[Amazon Athena]
    B --> C[QuickSight Datasets]
    C --> D[E-Commerce Executive Dashboard]
    C --> E[Marketing Funnel Analytics Dashboard]
```

## 3. E-Commerce Executive Dashboard

### Business Objective

Provide an executive view of sales performance, product categories, customer behavior and geographic revenue distribution.

### Dashboard Reports

| Report | Business Focus |
|---|---|
| [Sales Performance Overview](dashboards/ecommerce/Sales_Performance_Overview.pdf) | Revenue, orders and sales trends |
| [Product Performance and Category Analysis](dashboards/ecommerce/Product_Performance_%26_category_analysis.pdf) | Product categories and revenue rankings |
| [Customer Insights and RFM Segmentation](dashboards/ecommerce/Customer_Insights_%26_RFM_segmentation.pdf) | Customer behavior and segmentation |

### Key Performance Indicators

The documented POC dashboard showed the following values.

| KPI | Observed Value |
|---|---:|
| Total revenue | 13.31M |
| Total orders placed | 97.58K |
| Average order value | 169.21 |
| Average freight cost ratio | 0.32 |
| Customers across segments | 96.81K |

Values reflect the dashboard's configured queries and filters. Dashboard totals may differ from unfiltered Gold table counts.

### 3.1 Sales Performance Overview

The sales report provides an executive view of order activity and revenue trends.

Key visualizations include

- Revenue and order KPI cards
- Monthly revenue trends
- Revenue by customer state
- Product category revenue rankings
- Average order value
- Freight cost analysis

[View Sales Performance Overview PDF](dashboards/ecommerce/Sales_Performance_Overview.pdf)

### 3.2 Product Performance and Category Analysis

The product report supports analysis of product categories and their contribution to sales.

Key analytical use cases include

- Product category revenue
- Leading categories by revenue
- Monthly revenue by category
- Order volume by category
- Product performance comparison

[View Product Performance PDF](dashboards/ecommerce/Product_Performance_%26_category_analysis.pdf)

### 3.3 Customer Insights and RFM Segmentation

The customer report presents customer segments and purchasing behavior.

RFM analysis evaluates customers across three measures.

| Measure | Meaning |
|---|---|
| Recency | Time since the most recent purchase |
| Frequency | Number of purchases within the analysis period |
| Monetary | Amount spent within the analysis period |

The POC dashboard includes segments such as

- Champions
- Loyal
- At Risk - High Value
- Potential
- New Customers
- Lost / Dormant

The POC uses `customer_id` as the customer business key. The source's `customer_unique_id` was not retained, which limits repeat-customer analysis across orders.

[View Customer Insights PDF](dashboards/ecommerce/Customer_Insights_%26_RFM_segmentation.pdf)

### Relevant Gold Tables

- `fact_order`
- `fact_order_item`
- `dim_customer`
- `dim_product`
- `dim_category`
- `dim_date`

### Dashboard Filters

The documented dashboard includes filters for

- Customer segment
- Customer state
- Customer spend range
- Recency range
- RFM score range
- Product category

## 4. Marketing Funnel Analytics Dashboard

### Business Objective

Analyze lead acquisition, conversion performance, business segments and declared seller revenue profiles.

### Dashboard Reports

| Report | Business Focus |
|---|---|
| [Executive Overview](dashboards/marketing/Executive_Overview.pdf) | Lead volume, conversions and revenue metrics |
| [Revenue and Trends](dashboards/marketing/Revenue_%26_Trends.pdf) | Revenue profiles and trends over time |
| [Lead Origin Deep Dive](dashboards/marketing/Lead_Origin_Deep_Dive.pdf) | Acquisition-channel analysis |
| [Conversion and Funnel Analysis](dashboards/marketing/Conversion_%26_Funnel_Analysis.pdf) | Lead-to-deal conversion performance |

### Key Performance Indicators

The documented POC dashboard showed the following values.

| KPI | Observed Value |
|---|---:|
| Marketing qualified leads | 67.54K |
| Deals won | 7.29K |
| Total orders placed | 3.15K |
| Total gross revenue | 411.54K |
| MQL-to-deal conversion rate | 10.8% |
| Revenue per lead | 6.09 |

Values reflect the documented dashboard export and its query definitions.

The Gold model also contains `declared_monthly_revenue`, which represents a seller's reported revenue profile. Its sum should be distinguished from actual marketplace sales revenue.

### 4.1 Executive Overview

The executive report summarizes marketing funnel performance.

Key visualizations include

- Marketing qualified lead count
- Won deal count
- Conversion rate
- Revenue trends
- Monthly leads versus deals won

[View Executive Overview PDF](dashboards/marketing/Executive_Overview.pdf)

### 4.2 Revenue and Trends

This report supports analysis of revenue-related metrics over time and across acquisition channels.

Analytical use cases include

- Monthly revenue trends
- Revenue by lead origin
- Business segment comparisons
- Declared seller revenue profiles

[View Revenue and Trends PDF](dashboards/marketing/Revenue_%26_Trends.pdf)

### 4.3 Lead Origin Deep Dive

This report compares lead acquisition channels.

The dataset includes origins such as

- Organic search
- Paid search
- Social
- Email
- Referral
- Direct traffic
- Other

[View Lead Origin Deep Dive PDF](dashboards/marketing/Lead_Origin_Deep_Dive.pdf)

### 4.4 Conversion and Funnel Analysis

This report focuses on lead progression and conversion outcomes.

Analytical use cases include

- Lead-to-deal conversion rate
- Converted versus unconverted leads
- Conversion trends
- Time to conversion
- Conversion by acquisition channel

[View Conversion and Funnel Analysis PDF](dashboards/marketing/Conversion_%26_Funnel_Analysis.pdf)

### Relevant Gold Tables

- `fact_marketing_funnel`
- `dim_lead`
- `dim_seller`
- `dim_date`

### Conversion Rate

The conversion rate measures the proportion of qualified leads that converted into won deals.

```text
Conversion Rate = Won Leads / Total Qualified Leads × 100
```

Use a consistent lead population and reporting period when calculating this metric.

### Dashboard Filters

The documented dashboard includes filters for

- Lead origin
- Year and month

## 5. Dashboard Data Flow

```mermaid
sequenceDiagram
    participant G as Gold Iceberg Tables
    participant A as Amazon Athena
    participant Q as QuickSight Dataset
    participant D as Dashboard

    A->>G: Query curated tables
    G-->>A: Return analytical results
    A-->>Q: Provide query results
    Q->>D: Supply dashboard data
```

## 6. Data Validation

Dashboard results were compared with the underlying curated datasets.

The POC recorded

- 67,540 marketing qualified leads
- 7,292 closed deals in Silver
- 67,540 rows in the Gold marketing funnel fact

The documented dashboard lead and won-deal totals aligned with these counts after rounding.

### Example Athena Validation Query

```sql
SELECT
    COUNT(*) AS total_leads,
    SUM(CASE WHEN is_converted THEN 1 ELSE 0 END) AS won_leads,
    ROUND(
        100.0 * SUM(CASE WHEN is_converted THEN 1 ELSE 0 END)
        / NULLIF(COUNT(*), 0),
        2
    ) AS conversion_rate_pct
FROM ecommerce_gold.fact_marketing_funnel;
```

## 7. Business Value

The dashboards demonstrate how the lakehouse supports

- Executive reporting
- Sales and revenue analysis
- Product category performance
- Customer segmentation
- Geographic analysis
- Marketing acquisition analysis
- Lead conversion tracking

## 8. Dashboard Report Repository

All seven exported reports are stored under `docs/dashboards/`.

```text
dashboards/
├── ecommerce/
│   ├── Customer_Insights_&_RFM_segmentation.pdf
│   ├── Product_Performance_&_category_analysis.pdf
│   └── Sales_Performance_Overview.pdf
└── marketing/
    ├── Conversion_&_Funnel_Analysis.pdf
    ├── Executive_Overview.pdf
    ├── Lead_Origin_Deep_Dive.pdf
    └── Revenue_&_Trends.pdf
```

These PDFs provide a static view of the QuickSight dashboards developed during the POC.

## 9. Related Documentation

- [Project README](../README.md)
- [Architecture](architecture.md)
- [Gold Data Model](data-model.md)
- [Data Quality](data-quality.md)
- [Operations Runbook](operations-runbook.md)
- [E-commerce Analytics SQL](../sql/analytics/ecommerce_analytics.sql)
- [Marketing Analytics SQL](../sql/analytics/marketing_analytics.sql)