# Amazon QuickSight Dashboards

## 1. Overview

The AWS Medallion Lakehouse supports business intelligence through Amazon QuickSight.

Two dashboards were developed using custom Amazon Athena queries over the Gold-layer Apache Iceberg tables.

- E-Commerce Executive Dashboard
- Marketing Funnel Analytics Dashboard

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

### Dashboard Pages

| Page | Purpose |
|---|---|
| Sales Performance Overview | Monitor revenue, orders and sales trends |
| Product Performance and Category Analysis | Identify leading products and categories |
| Customer Insights and RFM Segmentation | Analyze customer purchasing behavior |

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

### Analytical Visualizations

The dashboard includes

- Revenue and order KPI cards
- Monthly revenue trends
- Product category revenue rankings
- Revenue by customer state
- Customer segmentation
- Monthly revenue by product category

### Customer Segmentation

RFM analysis evaluates customer behavior across three measures.

| Measure | Meaning |
|---|---|
| Recency | Time since the customer's most recent purchase |
| Frequency | Number of purchases within the analysis period |
| Monetary | Amount spent by the customer |

The dashboard uses customer segments such as

- Champions
- Loyal
- At Risk - High Value
- Potential
- New Customers
- Lost / Dormant

### Gold Tables Used

Relevant Gold tables include

- `fact_order`
- `fact_order_item`
- `dim_customer`
- `dim_product`
- `dim_category`
- `dim_date`

### Dashboard Filters

The POC dashboard includes filters for

- Customer segment
- Customer state
- Customer spend range
- Recency range
- RFM score range
- Product category

### Dashboard Screenshot

Add the executive dashboard screenshot to

`docs/images/ecommerce-dashboard.png`

Once the image is available, embed it using

```markdown
![E-Commerce Executive Dashboard](images/ecommerce-dashboard.png)
```

## 4. Marketing Funnel Analytics Dashboard

### Business Objective

Analyze lead acquisition, conversion performance, business segments and revenue trends.

### Dashboard Pages

| Page | Purpose |
|---|---|
| Executive Overview | Monitor lead volume, conversions and revenue |
| Revenue and Trends | Analyze revenue over time |
| Lead Origin Deep Dive | Compare acquisition channels |
| Conversion and Funnel Analysis | Evaluate lead-to-deal conversion |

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

### Analytical Visualizations

The dashboard includes

- Marketing qualified lead count
- Won deal count
- Lead conversion rate
- Monthly revenue trends
- Revenue by lead origin
- Monthly leads versus deals won
- Acquisition-channel analysis
- Conversion analysis

### Lead Acquisition Channels

The dataset includes origins such as

- Organic search
- Paid search
- Social
- Email
- Referral
- Direct traffic
- Other

### Gold Tables Used

Relevant Gold tables include

- `fact_marketing_funnel`
- `dim_lead`
- `dim_seller`
- `dim_date`

### Conversion Rate

The conversion rate measures the proportion of qualified leads that converted into won deals.

```text
Conversion Rate = Won Leads / Total Qualified Leads × 100
```

When calculating this metric, use a consistent lead population and reporting period.

### Dashboard Filters

The documented dashboard includes filters for

- Lead origin
- Year and month

### Dashboard Screenshot

Add the marketing dashboard screenshot to

`docs/images/marketing-dashboard.png`

Once the image is available, embed it using

```markdown
![Marketing Funnel Analytics Dashboard](images/marketing-dashboard.png)
```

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

Additional validation can be performed through Athena.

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

## 8. Related Documentation

- [Project README](../README.md)
- [Architecture](architecture.md)
- [Gold Data Model](data-model.md)
- [Data Quality](data-quality.md)
- [Operations Runbook](operations-runbook.md)