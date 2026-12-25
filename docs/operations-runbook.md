# Lakehouse Operations Runbook

## 1. Purpose

This runbook documents the operational procedures for the AWS Medallion Lakehouse POC.

It covers scheduled and manual executions, pipeline monitoring, troubleshooting, data reprocessing and validation.

## 2. Operational Overview

| Component | Normal Operation | Monitoring |
|---|---|---|
| AWS DMS | Continuous PostgreSQL CDC | DMS task statistics |
| Marketing Lambda | Weekly CSV generation | CloudWatch logs |
| E-commerce Silver | Incremental CDC processing | Glue job logs |
| Marketing Silver | Incremental CSV processing | Glue job logs and bookmarks |
| Gold | Dimensional model processing | Glue logs and checkpoint status |
| Step Functions | Weekly pipeline orchestration | Execution history |
| Amazon SNS | Success and failure notifications | Notification delivery |
| Amazon Athena | Data validation and analytics | Query results |
| Amazon QuickSight | Dashboard reporting | Dataset refresh status |

## 3. Normal Pipeline Execution

### 3.1 Scheduled Workflow

The POC uses the following processing sequence.

1. AWS DMS continuously replicates PostgreSQL changes to Bronze.
2. AWS Lambda generates marketing CSV exports on Wednesday.
3. EventBridge Scheduler triggers the pipeline on Friday.
4. Step Functions runs both Silver jobs in parallel.
5. The Gold job starts after both Silver jobs succeed.
6. SNS publishes the execution outcome.
7. Athena is used to validate curated data.
8. QuickSight consumes the Gold datasets.

The original weekly schedules used 12:30 PM India Standard Time.

Schedule expressions and active date ranges should be checked before running a new demo environment.

### 3.2 Expected Results

A successful execution should produce

- Successful Silver Glue job runs
- Successful Gold Glue job run
- Updated Silver tables where source data changed
- Updated Gold dimensions and facts where applicable
- Successful checkpoint updates
- SNS success notification

A documented POC execution completed in 10 minutes and 46 seconds.

Actual runtime depends on data volume and Glue capacity.

## 4. Manual Pipeline Execution

Manual execution is useful for demonstrations, validation and testing.

### Procedure

1. Confirm that the DMS task has completed its initial load.
2. Confirm that the required marketing CSV files are available in Bronze.
3. Open the AWS Step Functions console.
4. Select the lakehouse state machine.
5. Start a new execution using the expected input.
6. Monitor both Silver branches.
7. Confirm that Gold starts after both Silver jobs succeed.
8. Review the final execution status.
9. Validate the resulting tables using Athena.

Avoid starting overlapping Gold executions because the POC allocates surrogate keys using existing table maximums.

## 5. Monitoring Procedures

### 5.1 Step Functions

Review

- Execution status
- Failed states
- Retry attempts
- State input and output
- Execution duration

If an execution fails, identify the failing state before rerunning the pipeline.

### 5.2 AWS Glue

Review the job logs for

- Source files processed
- Input record counts
- Valid record counts
- Rejected record counts
- Iceberg MERGE results
- Checkpoint updates
- Job errors and execution duration

### 5.3 Amazon CloudWatch

Use CloudWatch logs and metrics to investigate

- Glue job exceptions
- Processing failures
- Unexpected validation counts
- Long-running jobs
- Lambda execution errors

### 5.4 Amazon SNS

Confirm that the expected success or failure notification was published.

If a notification is missing, inspect the Step Functions execution history to determine whether the notification state completed.

## 6. Silver Reprocessing

Silver reprocessing may be needed when

- Validation rules change.
- Source records are corrected.
- A checkpoint does not reflect the intended processing boundary.
- A previous run produced incorrect results.

### 6.1 E-commerce Silver

The e-commerce job uses a custom S3 checkpoint to identify new Bronze files.

Before reprocessing

1. Identify the affected source tables and files.
2. Review the current checkpoint values.
3. Determine whether the correction requires replaying specific files or rebuilding an affected table.
4. Preserve the current checkpoint and table state before changing them.
5. Confirm the intended replay scope.
6. Run the affected Glue job.
7. Review quarantine output and reconciliation counts.
8. Run Gold after Silver validation succeeds.

Removing a checkpoint can cause the job to read all available Bronze files.

A full replay needs additional review because historical CDC files may contain several events for the same business key.

### 6.2 Marketing Silver

The marketing job uses Glue job bookmarks to track processed CSV files.

Before reprocessing

1. Identify the affected CSV files.
2. Review the current bookmark state.
3. Determine whether a targeted replay or full reprocessing is appropriate.
4. Preserve the current table state.
5. Reset or rewind the bookmark only when the replay scope is understood.
6. Run the marketing Silver job.
7. Review duplicate rejection and lead-to-deal validation results.

Batch composition can affect duplicate rejection in the current POC.

Compare the resulting counts with the expected source records.

## 7. Gold Rerun

Gold processing may need to be repeated after

- Silver corrections
- Changes to dimensional logic
- Changes to fact calculations
- A failed Gold execution

### Procedure

1. Confirm that the required Silver tables are available.
2. Review the previous Gold execution and checkpoint status.
3. Confirm that no other Gold job is running.
4. Start the Gold Glue job.
5. Review SCD Type 2 processing and integrity checks.
6. Confirm that fact writes complete successfully.
7. Verify checkpoint status.
8. Run the Athena validation queries.

The Gold job compares Silver snapshot IDs with its stored checkpoint.

A change to code alone may not produce a new Silver snapshot. A controlled rerun may therefore require an explicit reprocessing mechanism.

## 8. Data Quality Investigation

When rejected records increase unexpectedly

1. Identify the affected Silver table.
2. Review the corresponding quarantine dataset.
3. Inspect the validation reason columns.
4. Group errors by rule and source file.
5. Determine whether the issue comes from source data or validation logic.
6. Correct the appropriate source or transformation.
7. Reprocess the affected records.
8. Reconcile the output.

Common rejection reasons include

| Reason | Example |
|---|---|
| Missing primary key | Null customer ID |
| Required field missing | Empty order status |
| Invalid format | Invalid customer state code |
| Invalid range | Negative payment value |
| Future date | Purchase date in the future |
| Missing foreign key | Order references a rejected customer |
| Duplicate identifier | Repeated marketing lead ID within a batch |

## 9. Troubleshooting

| Symptom | Possible Cause | Investigation |
|---|---|---|
| Silver job fails | Schema or transformation error | Review Glue logs |
| No new e-commerce records | No new files or checkpoint boundary | Compare file modification times with the checkpoint |
| No new marketing records | Bookmark already processed the files | Review Glue bookmark state |
| High rejection count | Validation rule or source data issue | Inspect quarantine reasons |
| Gold fails on duplicate keys | Duplicate source records or incorrect grain | Check Silver and Gold key distributions |
| Gold fails on SCD history | Invalid dimension version windows | Review dimension history |
| Missing dimension references | No matching dimension version | Check business keys and effective dates |
| Pipeline does not start | Schedule inactive or outside its date range | Review EventBridge schedule |
| DMS changes missing | Replication delay or task issue | Review DMS task status and statistics |
| Dashboard shows old data | Dataset refresh has not completed | Review QuickSight dataset refresh status |

## 10. Post-Run Validation

Use Amazon Athena to verify the resulting data.

### 10.1 Gold Fact Counts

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

### 10.2 Current Customer Version Check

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

### 10.3 Order Item Dimension References

```sql
SELECT COUNT(*) AS null_key_count
FROM ecommerce_gold.fact_order_item
WHERE customer_key IS NULL
   OR product_key IS NULL
   OR seller_key IS NULL;
```

The documented clean POC run returned zero.

### 10.4 Product History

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

Replace the example product ID with the product being investigated.

## 11. Recovery Considerations

Iceberg writes are transactional at the table level.

A pipeline failure can occur after some tables have already been updated.

Before retrying a failed run

- Identify which tables were written successfully.
- Review the checkpoint status.
- Confirm the intended source data boundary.
- Check for duplicate business keys.
- Verify that replaying the affected data will preserve expected results.

Quarantine datasets may contain records from earlier attempts. Account for these when interpreting error counts.

## 12. POC Demo Checklist

Before a demonstration

- [ ] DMS task is running or the required Bronze data is available.
- [ ] Marketing CSV files are available.
- [ ] Silver Glue jobs have completed successfully.
- [ ] Gold Glue job has completed successfully.
- [ ] Athena validation queries return expected results.
- [ ] SCD Type 2 history is available for the demonstration.
- [ ] QuickSight datasets are refreshed.
- [ ] Both dashboards display the expected metrics.
- [ ] Step Functions execution history is available.

## 13. Known Operational Limitations

- Geolocations uses a non-unique ZIP prefix and is best treated as reference data for this POC.
- Silver reconciliation mismatches are logged.
- Gold reads complete relevant Silver tables during processing.
- SCD Type 2 effective dates use Gold processing time.
- Scheduled executions depend on the configured active date range.
- The POC uses manually configured AWS orchestration resources.

## 14. Future Improvements

Potential operational improvements include

- Automated data quality tests
- Stronger reconciliation failure handling
- More reliable CDC event ordering
- Targeted incremental Gold processing
- Iceberg compaction and snapshot maintenance
- Automated deployment procedures
- Additional operational metrics

## 15. Related Documentation

- [Project README](../README.md)
- [Architecture](architecture.md)
- [Gold Data Model](data-model.md)
- [Pipeline Orchestration](orchestration.md)
- [Data Quality](data-quality.md)