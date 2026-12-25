# Cost and Capacity Planning

## 1. Overview

The AWS Medallion Lakehouse POC was designed to demonstrate end-to-end data engineering using a small AWS environment.

This document covers compute capacity, observed pipeline performance, estimated monthly costs and considerations for scaling the architecture.

## 2. AWS Resource Capacity

| Component | Configuration | Usage Pattern |
|---|---|---|
| E-commerce Silver Glue | 2 × G.1X workers, 2 DPU | Weekly |
| Marketing Silver Glue | 2 × G.1X workers, 2 DPU | Weekly |
| Gold Glue | 2 × G.2X workers, 4 DPU | Weekly |
| AWS DMS | dms.t3.medium, 50 GB | Continuous CDC |
| Amazon RDS | PostgreSQL, small single-AZ instance | Source database |
| AWS Lambda | Python 3.12 | Weekly CSV generation |
| Amazon S3 | Three lakehouse zones | Storage |
| Amazon Athena | On-demand SQL queries | Analytics and validation |
| Amazon QuickSight | Dashboard datasets | Business intelligence |
| AWS Step Functions | Standard workflow | Pipeline orchestration |

DPU refers to a Data Processing Unit.

The POC uses separate compute capacity for each Glue job.

## 3. Dataset Scale

The source database contains approximately 1.45 million records across eight e-commerce tables.

The marketing ingestion flow generates CSV files independently of database replication.

### Curated Dataset Sizes

| Table | Documented Row Count |
|---|---:|
| `silver.customers` | 99,445 |
| `silver.orders` | 99,475 |
| `silver.order_items` | 111,059 |
| `silver.order_payments` | 103,920 |
| `silver.products` | 33,328 |
| `silver.sellers` | 3,095 |
| `silver.geolocations` | 1,000,163 |
| `silver.marketing_qualified_leads` | 67,540 |
| `silver.closed_deals` | 7,292 |

Counts reflect the documented clean reprocessing run.

## 4. Observed Pipeline Performance

A successful end-to-end execution completed in **10 minutes and 46 seconds**.

| Processing Stage | Capacity | Observed Duration |
|---|---|---|
| E-commerce Silver | 2 DPU | 1.5–5 minutes |
| Marketing Silver | 2 DPU | 1–2 minutes |
| Gold | 4 DPU | 6.5–8 minutes |
| Example full execution | Parallel Silver, sequential Gold | 10 minutes 46 seconds |

The two Silver jobs run in parallel.

The Gold job accounted for approximately 72% of the example execution time, making it the main processing optimization opportunity.

These results reflect the POC workload and should not be treated as production performance guarantees.

## 5. Glue Compute Consumption

An approximate DPU-hour calculation helps estimate processing consumption.

```text
DPU-hours = DPU capacity × runtime in hours
```

### Example Calculation

| Job | DPU | Example Runtime | Approximate DPU-hours |
|---|---:|---:|---:|
| E-commerce Silver | 2 | 3 min | 0.10 |
| Marketing Silver | 2 | 2 min | 0.07 |
| Gold | 4 | 7.77 min | 0.52 |
| Total | | | 0.69 |

The example pipeline consumes approximately **0.7 DPU-hours** of Glue compute.

Actual billing depends on the configured workers, billed duration, pricing region and applicable billing rules.

## 6. Estimated Monthly Cost

The POC documentation includes an AWS Pricing Calculator estimate dated 28 October 2026.

The estimate used US East (Ohio) pricing assumptions. The documented deployment region was US East (N. Virginia).

The figures below are historical estimates in USD and exclude taxes.

| AWS Service | Estimated Monthly Cost |
|---|---:|
| Amazon VPC | $95.00 |
| AWS DMS | $53.29 |
| Amazon RDS | $41.43 |
| Amazon QuickSight | $24.00 |
| Amazon CloudWatch | $15.00 |
| Amazon Athena | $2.23 |
| Amazon S3 | $0.03 |
| AWS Glue | $0.01 |
| AWS Step Functions | $0.00 |
| AWS Lambda | $0.00 |
| Amazon SNS | $0.00 |
| **Total** | **$230.99** |

The annualized estimate was $2,771.88.

The calculator used simplified workload assumptions. Values rounded to zero do not guarantee zero charges.

For a deployment estimate, recalculate each service using the target region, actual runtime, worker capacity, storage and query volumes.

## 7. Cost Distribution

The largest estimated monthly components were

- Amazon VPC
- AWS DMS
- Amazon RDS
- Amazon QuickSight
- Amazon CloudWatch

VPC, DMS and RDS together accounted for approximately **82%** of the documented estimate.

The continuously running components represented a larger share of the estimated cost than the weekly Glue transformations.

## 8. Scaling Considerations

### 8.1 AWS Glue

As data volume increases, consider

- Adjusting worker count based on measured job behavior.
- Evaluating Glue auto scaling for variable workloads.
- Reducing repeated Spark actions.
- Persisting reused DataFrames when beneficial.
- Processing changed records selectively.
- Reviewing shuffle and join behavior.

### 8.2 Apache Iceberg

For larger tables, evaluate

- Partition strategies based on query patterns.
- Targeted MERGE operations.
- Data file compaction.
- Snapshot expiration and table maintenance.
- Incremental reads where supported by the processing design.

Partitioning should account for table size and query selectivity.

The POC's finer-grained partitions can produce small files at the current data volume.

### 8.3 Gold Processing

The Gold job reads complete relevant Silver tables when building the dimensional model.

At larger scale, consider

- Identifying changed source records.
- Updating affected dimension members.
- Recomputing affected facts.
- Preserving SCD Type 2 history during incremental updates.
- Skipping processing when no source changes require work.

Any incremental redesign should account for deletes and changes that affect multiple facts.

### 8.4 AWS DMS

Replication capacity should be sized according to

- Source change rate
- Replication latency
- Transaction volume
- Source and target throughput
- Availability requirements

The POC uses a single-AZ replication instance.

Availability and capacity requirements may differ for a production deployment.

### 8.5 Athena

Athena query costs depend on data scanned.

Potential improvements include

- Selecting only required columns.
- Filtering on relevant partitions.
- Reviewing query execution statistics.
- Using columnar storage effectively.
- Avoiding unnecessary repeated scans.

## 9. Demo Environment Cost Management

For an intermittently used POC environment, review

- Whether continuous replication is needed between demonstrations.
- Whether scheduled executions should run during idle periods.
- Whether Glue worker sizing matches the workload.
- Whether data retention periods match operational needs.
- Whether dashboard usage matches the selected QuickSight capacity.

Stopping or pausing components can affect replication and recovery requirements. Plan the next startup and data catch-up before changing the operating schedule.

## 10. Current Limitations

| Limitation | Potential Improvement |
|---|---|
| Gold reads complete Silver tables | Introduce targeted incremental processing |
| Some fact partitions are small | Evaluate coarser partitioning |
| Glue capacity is fixed | Evaluate workload-based scaling |
| DMS runs continuously | Align runtime with demo requirements |
| Cost estimate uses simplified assumptions | Recalculate using measured usage |
| Table maintenance is manual | Schedule appropriate Iceberg maintenance |

## 11. Future Performance Testing

A larger-scale evaluation could measure

- Processing time at increasing data volumes.
- Glue DPU-hours per execution.
- CDC replication latency.
- Iceberg file counts and average file sizes.
- Athena data scanned per query.
- Gold processing time per changed record.
- Monthly cost under different execution schedules.

These measurements would help establish capacity requirements for future deployments.

## 12. Related Documentation

- [Project README](../README.md)
- [Architecture](architecture.md)
- [Gold Data Model](data-model.md)
- [Pipeline Orchestration](orchestration.md)
- [Operations Runbook](operations-runbook.md)