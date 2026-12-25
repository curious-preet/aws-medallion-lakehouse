# Pipeline Orchestration

## 1. Overview

The AWS Medallion Lakehouse uses AWS Step Functions to orchestrate the Silver and Gold transformation jobs.

Amazon EventBridge Scheduler triggers the pipeline on a weekly schedule. AWS Lambda generates marketing CSV files independently, while AWS DMS continuously captures PostgreSQL changes.

## 2. Orchestration Architecture

```mermaid
flowchart TD
    A[EventBridge Scheduler] --> B[AWS Step Functions]

    B --> C[Parallel Silver Processing]

    subgraph Silver["Parallel Silver Jobs"]
        D[E-commerce Glue Job]
        E[Marketing Glue Job]
    end

    C --> D
    C --> E

    D --> F[Both Silver Jobs Succeeded]
    E --> F

    F --> G[Gold Dimensional Model Job]
    G --> H[SNS Success Notification]
    H --> I[Pipeline Succeeded]

    C -.-> J[SNS Silver Failure Notification]
    G -.-> K[SNS Gold Failure Notification]

    J --> L[Pipeline Failed]
    K --> L
```

## 3. AWS Service Responsibilities

| Service | Responsibility |
|---|---|
| AWS Step Functions | Coordinate Glue jobs and manage execution dependencies |
| Amazon EventBridge Scheduler | Trigger scheduled pipeline and Lambda executions |
| AWS Glue | Run PySpark transformation jobs |
| Amazon SNS | Publish pipeline success and failure notifications |
| Amazon CloudWatch | Capture Glue logs and operational metrics |
| AWS Lambda | Generate marketing CSV files |
| AWS DMS | Continuously replicate PostgreSQL changes to Bronze |

## 4. Pipeline Execution Flow

### Step 1 — Scheduled Trigger

EventBridge Scheduler starts the Step Functions state machine according to the configured schedule.

The pipeline can also be started manually for testing and demonstrations.

### Step 2 — Parallel Silver Processing

Two Glue jobs run concurrently.

**E-commerce Silver**

- Reads new DMS Parquet files.
- Processes insert, update and delete operations.
- Validates records and foreign-key relationships.
- Writes rejected records to quarantine datasets.
- Merges valid records into Silver Iceberg tables.
- Updates processing checkpoints after successful processing.

**Marketing Silver**

- Reads new marketing CSV files.
- Standardizes and validates lead and deal records.
- Checks duplicate identifiers.
- Validates lead-to-deal relationships.
- Merges valid records into Silver Iceberg tables.
- Uses Glue job bookmarks to track processed files.

### Step 3 — Gold Processing

After both Silver jobs succeed, Step Functions starts the Gold Glue job.

The Gold job performs

- Silver snapshot change detection.
- Dimension construction.
- SCD Type 2 processing.
- Surrogate key management.
- Fact table construction.
- Point-in-time dimension lookups.
- Data integrity validation.
- Iceberg MERGE operations.
- Checkpoint updates.

### Step 4 — Success Notification

When Gold processing completes successfully, Step Functions publishes a success notification through Amazon SNS.

The state machine then ends with a successful execution status.

## 5. State Machine Design

| State | Type | Purpose |
|---|---|---|
| Silver Processing | Parallel | Run both Silver jobs |
| E-commerce Silver | Glue job integration | Process e-commerce data |
| Marketing Silver | Glue job integration | Process marketing data |
| Gold Processing | Glue job integration | Build the dimensional model |
| Notify Success | SNS integration | Publish success notification |
| Notify Silver Failure | SNS integration | Publish Silver failure notification |
| Notify Gold Failure | SNS integration | Publish Gold failure notification |
| Pipeline Succeeded | Succeed | End successful execution |
| Pipeline Failed | Fail | End failed execution |

## 6. Scheduling

The POC uses separate schedules for marketing data generation and pipeline processing.

| Component | Schedule | Purpose |
|---|---|---|
| Marketing Lambda | Wednesday | Generate marketing CSV exports |
| Lakehouse pipeline | Friday | Process available Bronze data |
| AWS DMS | Continuous | Capture PostgreSQL changes |

The documented weekly executions were scheduled for 12:30 PM India Standard Time.

The marketing generator runs before the pipeline so that new CSV files are available for Silver processing.

The original POC schedules were limited to a defined 2026 window. Schedule dates and time zones should be reviewed when reproducing the demo.

## 7. Retry and Failure Handling

Step Functions manages retries for the Glue job integrations.

| Setting | POC Configuration |
|---|---|
| Initial retry interval | 30 seconds |
| Backoff rate | 2 |
| Maximum retries | 2 |
| First retry delay | 30 seconds |
| Second retry delay | 60 seconds |

### Silver Failure

If a Silver job fails

1. Step Functions retries the failed Glue task according to the retry policy.
2. If retries are exhausted, the Silver failure handler runs.
3. SNS publishes a failure notification.
4. Gold processing does not begin.
5. The state machine ends with a failed status.

### Gold Failure

If the Gold job fails

1. Step Functions retries the Gold task.
2. If retries are exhausted, the Gold failure handler runs.
3. SNS publishes a failure notification.
4. The state machine ends with a failed status.

The Gold job records its checkpoint status to support investigation and reprocessing.

## 8. Glue Job Configuration

The POC used the following Glue job settings.

| Setting | E-commerce Silver | Marketing Silver | Gold |
|---|---|---|---|
| Glue version | 5.1 | 5.1 | 5.1 |
| Language | PySpark | PySpark | PySpark |
| Worker type | G.1X | G.1X | G.2X |
| Workers | 2 | 2 | 2 |
| DPU capacity | 2 | 2 | 4 |
| Glue bookmarks | Disabled | Enabled | Disabled |
| Progress tracking | Custom checkpoint | Glue bookmarks | Iceberg snapshot checkpoint |

## 9. Monitoring and Observability

### AWS Step Functions

Execution history provides visibility into

- State transitions
- Glue job dependencies
- Execution duration
- Retry attempts
- Failed states

### Amazon CloudWatch

CloudWatch supports monitoring through

- Glue job logs
- Transformation messages
- Data quality results
- Job metrics
- Error details

### Amazon SNS

SNS delivers pipeline notifications for

- Successful executions
- Silver processing failures
- Gold processing failures

## 10. Observed Performance

A successful POC execution completed in approximately 10 minutes and 46 seconds.

| Component | Observed Duration |
|---|---|
| E-commerce Silver | 1.5–5 minutes |
| Marketing Silver | 1–2 minutes |
| Gold | 6.5–8 minutes |
| Example complete pipeline | 10 minutes 46 seconds |

Silver jobs run in parallel, so their durations are not added together when calculating the elapsed Silver stage time.

These figures reflect the POC workload and Glue worker configuration.

## 11. Manual Execution

The pipeline can be triggered manually for demonstrations, validation and controlled reprocessing.

The execution sequence remains

1. Start the Step Functions state machine.
2. Wait for both Silver jobs to complete.
3. Run Gold after successful Silver processing.
4. Review the execution status and notifications.
5. Validate the resulting tables through Athena.

Before reprocessing, review the relevant job checkpoints and Glue bookmark state to determine which source files will be processed.

## 12. Design Decisions

| Decision | Rationale |
|---|---|
| Parallel Silver jobs | Independent source domains can be processed concurrently |
| Sequential Gold processing | Gold depends on completed Silver tables |
| Separate Lambda schedule | Marketing files are generated before transformation |
| Continuous DMS replication | Database changes are captured between scheduled runs |
| Centralized orchestration | Step Functions provides a visible execution workflow |
| Retry policies | Transient task failures can be retried |
| SNS notifications | Operators receive execution outcome messages |

## 13. Implementation Notes

The Step Functions state machine, EventBridge schedules and SNS notifications were configured manually in the AWS console for this POC.

The repository contains the three Glue PySpark scripts. This document describes the orchestration configuration used in the implementation.

Infrastructure as code and automated environment deployment are possible future enhancements.

## 14. Related Documentation

- [Project README](../README.md)
- [Architecture](architecture.md)
- [Gold Data Model](data-model.md)