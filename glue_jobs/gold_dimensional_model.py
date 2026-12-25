"""
Gold dimensional model - AWS Glue / Iceberg job (SCD Type 2 version).

Dimension strategy
------------------
SCD Type 2 (full history) : dim_customer, dim_seller, dim_product, dim_lead
Type 1 / static           : dim_date, dim_category, dim_payment_type

Every SCD Type 2 dimension carries:

    <dim>_key       surrogate key, unique per VERSION of a member
    effective_from  start of the version (inclusive)
    effective_to    end of the version (exclusive); 9999-12-31 while open
    is_current      true for the open version of each member
    row_hash        sha2 of the tracked attributes (change detection)

Load order
----------
1. Read Silver (latest record per primary key) and build dimension
   source frames.
2. Load dimensions (Type 1 merge / SCD Type 2 close-and-insert).
3. Re-read the Gold dimensions and build facts, resolving dimension
   keys AS OF the fact's event time (point-in-time join).
4. Validate and merge facts.
"""


import json
import sys
import time
from datetime import datetime, timezone
from typing import Any

import boto3
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ============================================================
# 1. INITIALIZATION
# ============================================================

args = getResolvedOptions(
    sys.argv,
    ["JOB_NAME"],
)

sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session

job = Job(glue_context)
job.init(args["JOB_NAME"], args)


# ============================================================
# 2. CONFIGURATION
# ============================================================

ICEBERG_CATALOG = "glue_catalog"

SILVER_DATABASE = "silver"
GOLD_DATABASE = "ecommerce_gold"

CHECKPOINT_BUCKET = "ecommerce-gold-bucket"
CHECKPOINT_KEY = (
    "checkpoints/gold_dimension_model/gold_dimension_fact_state.json"
)

RUN_TIMESTAMP = datetime.now(
    timezone.utc
).strftime("%Y%m%d_%H%M%S")

RUN_TIMESTAMP_ISO = datetime.now(
    timezone.utc
).isoformat()


# ------------------------------------------------------------
# SCD TYPE 2 SETTINGS
# ------------------------------------------------------------

# Start of the FIRST version of every dimension member. A very early
# date means historical and late-arriving facts still resolve to a
# dimension version.
SCD2_LOW_DATE = "1900-01-01 00:00:00"

# End of the currently open version.
SCD2_HIGH_DATE = "9999-12-31 00:00:00"

# Columns added to every SCD Type 2 dimension.
SCD2_COLUMNS = [
    "effective_from",
    "effective_to",
    "is_current",
    "row_hash",
]


# ============================================================
# 3. SOURCE TABLES
# ============================================================

SOURCE_TABLES = [
    "orders",
    "order_items",
    "order_payments",
    "customers",
    "sellers",
    "products",
    "product_category_name_translation",
    "marketing_qualified_leads",
    "closed_deals",
]


# ============================================================
# 4. GOLD TABLE REGISTRY
# ============================================================

DIMENSION_TABLES = [
    "dim_date",
    "dim_customer",
    "dim_product",
    "dim_category",
    "dim_seller",
    "dim_payment_type",
    "dim_lead",
]

FACT_TABLES = [
    "fact_order",
    "fact_order_item",
    "fact_payment",
    "fact_delivery",
    "fact_marketing_funnel",
]

ALL_GOLD_TABLES = (
    DIMENSION_TABLES
    + FACT_TABLES
)


# ------------------------------------------------------------
# SCD TYPE 2 DIMENSIONS
#
# natural_key     : business key identifying the member
# surrogate_key   : unique per VERSION of the member
# tracked_columns : a change in ANY of these closes the current
#                   version and opens a new one
#
# dim_date, dim_category and dim_payment_type stay Type 1 / static:
#   - dim_date is a calendar (never changes)
#   - dim_category is a lookup / translation table; changes are
#     corrections, and dim_product references its stable key
#   - dim_payment_type is a code list
# ------------------------------------------------------------

SCD2_DIMENSIONS = {

    "dim_customer": {
        "natural_key": "customer_id",
        "surrogate_key": "customer_key",
        "tracked_columns": [
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state",
        ],
        "partitions": ["customer_state"],
    },

    "dim_seller": {
        "natural_key": "seller_id",
        "surrogate_key": "seller_key",
        "tracked_columns": [
            "seller_zip_code_prefix",
            "seller_city",
            "seller_state",
        ],
        "partitions": ["seller_state"],
    },

    "dim_product": {
        "natural_key": "product_id",
        "surrogate_key": "product_key",
        "tracked_columns": [
            "category_key",
            "product_category_name",
            "product_name_lenght",
            "product_description_lenght",
            "product_photos_qty",
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
        ],
        "partitions": ["category_key"],
    },

    "dim_lead": {
        "natural_key": "mql_id",
        "surrogate_key": "mql_key",
        "tracked_columns": [
            "origin",
            "landing_page_id",
            "first_contact_date",
            "first_contact_date_key",
            "lead_type",
            "lead_behaviour_profile",
            "business_segment",
            "business_type",
            "declared_product_catalog_size",
            "declared_monthly_revenue",
        ],
        "partitions": ["origin"],
    },
}

TYPE1_DIMENSIONS = [
    table_name
    for table_name in DIMENSION_TABLES
    if table_name not in SCD2_DIMENSIONS
]


# ============================================================
# 5. TABLE HELPERS
# ============================================================

def iceberg_table(
    database: str,
    table_name: str,
) -> str:
    """
    Return fully qualified Iceberg table name.
    """
    return (
        f"{ICEBERG_CATALOG}."
        f"{database}."
        f"{table_name}"
    )


def silver_table(
    table_name: str,
) -> str:
    return iceberg_table(
        SILVER_DATABASE,
        table_name,
    )


def gold_table(
    table_name: str,
) -> str:
    return iceberg_table(
        GOLD_DATABASE,
        table_name,
    )


# ============================================================
# 6. CHECKPOINT MANAGER
# ============================================================

class ContentCheckpointManager:
    """
    Stores source Iceberg snapshot IDs in S3.

    The checkpoint is advanced only after Gold processing
    has completed successfully.
    """

    def __init__(
        self,
        bucket: str,
        key: str,
    ) -> None:

        self.s3 = boto3.client("s3")
        self.bucket = bucket
        self.key = key

    def load_state(
        self,
    ) -> dict[str, Any] | None:

        try:

            response = self.s3.get_object(
                Bucket=self.bucket,
                Key=self.key,
            )

            data = json.loads(
                response["Body"].read()
            )

            print(
                f"[CHECKPOINT] Loaded: "
                f"s3://{self.bucket}/{self.key}"
            )

            return data

        except self.s3.exceptions.NoSuchKey:

            print(
                "[CHECKPOINT] "
                "No previous checkpoint found."
            )

            return None

        except Exception as exc:  # noqa: BLE001

            message = str(exc)

            if (
                "NoSuchKey" in message
                or "404" in message
                or "Not Found" in message
            ):

                print(
                    "[CHECKPOINT] "
                    "No previous checkpoint found."
                )

                return None

            print(
                f"[CHECKPOINT] Load failed: {exc}"
            )

            return None

    def save_state(
        self,
        source_snapshots: dict[str, str | None],
        status: str,
        stats: dict[str, Any] | None = None,
    ) -> bool:

        checkpoint_data = {
            "last_successful_run": (
                RUN_TIMESTAMP_ISO
                if status == "SUCCESS"
                else None
            ),
            "run_timestamp": RUN_TIMESTAMP,
            "status": status,
            "source_snapshots": source_snapshots,
            "gold_tables": ALL_GOLD_TABLES,
            "stats": stats or {},
        }

        try:

            self.s3.put_object(
                Bucket=self.bucket,
                Key=self.key,
                Body=json.dumps(
                    checkpoint_data,
                    indent=2,
                    default=str,
                ).encode("utf-8"),
            )

            print(
                f"[CHECKPOINT] Saved: "
                f"s3://{self.bucket}/{self.key}"
            )

            return True

        except Exception as exc:  # noqa: BLE001

            print(
                f"[CHECKPOINT] Save failed: {exc}"
            )

            return False


# ============================================================
# 7. ICEBERG SNAPSHOT DETECTION
# ============================================================

def get_iceberg_snapshot_id(
    table_name: str,
) -> str | None:

    full_table = silver_table(
        table_name
    )

    try:

        snapshot_df = spark.sql(
            f"""
            SELECT
                snapshot_id,
                committed_at
            FROM {full_table}.snapshots
            ORDER BY committed_at DESC
            LIMIT 1
            """
        )

        row = snapshot_df.first()

        if row is None:

            print(
                f"[SNAPSHOT] No snapshot: "
                f"{full_table}"
            )

            return None

        snapshot_id = str(
            row["snapshot_id"]
        )

        committed_at = str(
            row["committed_at"]
        )

        print(
            f"[SNAPSHOT] {table_name} -> "
            f"{snapshot_id} | {committed_at}"
        )

        return snapshot_id

    except Exception as exc:

        print(
            f"[SNAPSHOT] Failed for "
            f"{full_table}: {exc}"
        )

        raise


def get_current_source_snapshots(
) -> dict[str, str | None]:

    snapshots = {}

    print(
        "\n"
        "====================================================\n"
        "CHECKING SILVER SOURCE SNAPSHOTS\n"
        "===================================================="
    )

    for table_name in SOURCE_TABLES:

        snapshots[table_name] = (
            get_iceberg_snapshot_id(
                table_name
            )
        )

    return snapshots


# ============================================================
# 8. SOURCE CHANGE DETECTION
# ============================================================

def find_changed_sources(
    current_snapshots: dict[str, str | None],
    previous_snapshots: dict[str, str | None],
) -> set[str]:

    changed = set()

    print(
        "\n"
        "====================================================\n"
        "SOURCE CHANGE DETECTION\n"
        "===================================================="
    )

    for table_name in SOURCE_TABLES:

        current = current_snapshots.get(
            table_name
        )

        previous = previous_snapshots.get(
            table_name
        )

        if previous is None:

            print(
                f"[NEW SOURCE] {table_name}"
            )

            changed.add(table_name)

        elif current != previous:

            print(
                f"[CHANGED] {table_name} | "
                f"{previous} -> {current}"
            )

            changed.add(table_name)

        else:

            print(
                f"[UNCHANGED] {table_name}"
            )

    return changed


# ============================================================
# 9. CREATE GOLD DATABASE
# ============================================================

spark.sql(
    f"""
    CREATE DATABASE IF NOT EXISTS
    {ICEBERG_CATALOG}.{GOLD_DATABASE}
    """
)


# ============================================================
# 10. PERSISTENT SURROGATE KEY ASSIGNMENT
# ============================================================

def assign_persistent_surrogate_key(
    df: DataFrame,
    table_name: str,
    natural_key: str,
    surrogate_key: str,
) -> DataFrame:
    """
    Assign stable surrogate keys.

    IMPORTANT:
    Existing Gold keys are preserved.

    New natural keys receive new keys after the current
    maximum surrogate key.

    This replaces the previous approach:

        row_number().over(Window.orderBy(...))

    which could renumber every existing dimension member
    when a new natural key appeared.

    Dimension rows that disappear from Silver are NOT deleted,
    so a returning natural key retains its original surrogate key.

    Used only for the Type 1 dimensions (dim_category,
    dim_payment_type). SCD Type 2 dimensions get one surrogate
    key per version from scd2_merge().
    """

    if natural_key not in df.columns:

        raise ValueError(
            f"{table_name}: "
            f"natural key '{natural_key}' "
            f"not found in DataFrame."
        )

    source = (
        df
        .filter(
            F.col(natural_key).isNotNull()
        )
        .dropDuplicates(
            [natural_key]
        )
    )

    full_table = gold_table(
        table_name
    )

    # --------------------------------------------------------
    # First load
    # --------------------------------------------------------

    if not spark.catalog.tableExists(
        full_table
    ):

        print(
            f"[SURROGATE KEY] "
            f"{table_name}: first load"
        )

        return (
            source
            .withColumn(
                surrogate_key,
                F.row_number().over(
                    Window.orderBy(
                        natural_key
                    )
                ).cast("long"),
            )
        )

    # --------------------------------------------------------
    # Existing dimension
    # --------------------------------------------------------

    existing = (
        spark.table(
            full_table
        )
        .select(
            natural_key,
            surrogate_key,
        )
        .filter(
            F.col(natural_key).isNotNull()
        )
        .dropDuplicates(
            [natural_key]
        )
    )

    existing_max_row = (
        existing
        .agg(
            F.max(
                F.col(surrogate_key)
            ).alias("max_key")
        )
        .first()
    )

    max_key = (
        int(existing_max_row["max_key"])
        if existing_max_row
        and existing_max_row["max_key"] is not None
        else 0
    )

    print(
        f"[SURROGATE KEY] {table_name}: "
        f"existing max key = {max_key}"
    )

    # --------------------------------------------------------
    # Preserve existing keys
    # --------------------------------------------------------

    matched = (
        source.alias("s")
        .join(
            existing.alias("e"),
            F.col(
                f"s.{natural_key}"
            )
            == F.col(
                f"e.{natural_key}"
            ),
            "left",
        )
        .select(
            F.col(
                f"s.{natural_key}"
            ).alias(natural_key),
            F.col(
                f"e.{surrogate_key}"
            ).alias(surrogate_key),
            *[
                F.col(
                    f"s.{column}"
                )
                for column in source.columns
                if column != natural_key
            ],
        )
    )

    # --------------------------------------------------------
    # Assign new keys only to new natural keys
    # --------------------------------------------------------

    new_key_window = Window.orderBy(
        F.col(natural_key)
    )

    result = (
        matched
        .withColumn(
            surrogate_key,
            F.when(
                F.col(
                    surrogate_key
                ).isNull(),
                F.lit(max_key)
                + F.row_number().over(
                    new_key_window
                ),
            )
            .otherwise(
                F.col(surrogate_key)
            )
            .cast("long"),
        )
    )

    return result


# ============================================================
# 11. GENERIC ICEBERG TABLE CREATION
# ============================================================

def create_iceberg_table_if_not_exists(
    df: DataFrame,
    table_name: str,
    partition_cols: list[str] | None = None,
) -> None:

    full_table = gold_table(
        table_name
    )

    if spark.catalog.tableExists(
        full_table
    ):

        return

    print(
        f"[CREATE] {full_table}"
    )

    temp_view = (
        f"create_{table_name}"
        .replace("-", "_")
        .replace(".", "_")
    )

    df.limit(0).createOrReplaceTempView(
        temp_view
    )

    try:

        if partition_cols:

            partition_spec = ", ".join(
                f"`{column}`"
                for column in partition_cols
            )

            spark.sql(
                f"""
                CREATE TABLE {full_table}
                USING iceberg
                PARTITIONED BY (
                    {partition_spec}
                )
                AS
                SELECT *
                FROM {temp_view}
                """
            )

        else:

            spark.sql(
                f"""
                CREATE TABLE {full_table}
                USING iceberg
                AS
                SELECT *
                FROM {temp_view}
                """
            )

    finally:

        try:

            spark.catalog.dropTempView(
                temp_view
            )

        except Exception:  # noqa: BLE001
            print(f"Failed to drop view = {temp_view}")


# ============================================================
# 12. GENERIC ICEBERG MERGE
# ============================================================

def iceberg_merge_sync(
    df: DataFrame,
    table_name: str,
    merge_keys: list[str],
    partition_cols: list[str] | None = None,
    delete_missing: bool = True,
) -> dict[str, Any]:

    """
    Synchronize a Gold Iceberg table.

    delete_missing=True:
        Use for complete-state fact tables.

    delete_missing=False:
        Use for dimensions.

    Dimensions intentionally retain members that disappear from
    Silver so their surrogate keys can be reused if the member
    later returns.
    """

    start_time = time.time()

    full_table = gold_table(
        table_name
    )

    print(
        "\n"
        "----------------------------------------------------"
    )

    print(
        f"[SYNC] {full_table}"
    )

    print(
        f"[KEYS] {merge_keys}"
    )

    print(
        f"[DELETE MISSING] {delete_missing}"
    )

    # --------------------------------------------------------
    # Validate merge keys
    # --------------------------------------------------------

    missing_keys = [
        key
        for key in merge_keys
        if key not in df.columns
    ]

    if missing_keys:

        raise ValueError(
            f"{table_name} missing keys: "
            f"{missing_keys}"
        )

    # --------------------------------------------------------
    # Create table
    # --------------------------------------------------------

    create_iceberg_table_if_not_exists(
        df=df,
        table_name=table_name,
        partition_cols=partition_cols,
    )

    # --------------------------------------------------------
    # Duplicate key validation
    # --------------------------------------------------------

    duplicate_count = (
        df
        .groupBy(*merge_keys)
        .count()
        .filter(
            F.col("count") > 1
        )
        .limit(1)
        .count()
    )

    if duplicate_count > 0:

        raise ValueError(
            f"Duplicate business keys detected "
            f"for {table_name}: "
            f"{merge_keys}"
        )

    # --------------------------------------------------------
    # Temporary view
    # --------------------------------------------------------

    view_name = (
        f"src_{table_name}"
        .replace("-", "_")
        .replace(".", "_")
    )

    df.createOrReplaceTempView(
        view_name
    )

    try:

        merge_condition = " AND ".join(
            f"t.`{key}` <=> s.`{key}`"
            for key in merge_keys
        )

        target_columns = (
            spark.table(
                full_table
            ).columns
        )

        source_columns = df.columns

        # Only update columns that exist in both
        # target and source.
        update_columns = [
            column
            for column in source_columns
            if column not in merge_keys
            and column in target_columns
        ]

        if update_columns:

            update_set = ", ".join(
                f"t.`{column}` = s.`{column}`"
                for column in update_columns
            )

            matched_clause = (
                f"WHEN MATCHED THEN "
                f"UPDATE SET {update_set}"
            )

        else:

            matched_clause = ""

        insert_columns = ", ".join(
            f"`{column}`"
            for column in source_columns
            if column in target_columns
        )

        insert_values = ", ".join(
            f"s.`{column}`"
            for column in source_columns
            if column in target_columns
        )

        merge_sql = f"""
            MERGE INTO {full_table} t
            USING {view_name} s
            ON {merge_condition}

            {matched_clause}

            WHEN NOT MATCHED THEN
                INSERT ({insert_columns})
                VALUES ({insert_values})
        """

        print(
            f"[MERGE] {full_table}"
        )

        spark.sql(
            merge_sql
        )

        # ----------------------------------------------------
        # Delete rows no longer present.
        #
        # ONLY facts use this behavior.
        #
        # Dimensions retain retired members so their
        # surrogate keys remain stable.
        # ----------------------------------------------------

        if delete_missing:

            delete_sql = f"""
                DELETE FROM {full_table} t
                WHERE NOT EXISTS (
                    SELECT 1
                    FROM {view_name} s
                    WHERE {merge_condition}
                )
            """

            print(
                f"[DELETE SYNC] {full_table}"
            )

            spark.sql(
                delete_sql
            )

        row_count = df.count()

        elapsed = round(
            time.time() - start_time,
            2,
        )

        print(
            f"[SUCCESS] {table_name} | "
            f"rows={row_count} | "
            f"duration={elapsed}s"
        )

        return {
            "table": table_name,
            "status": "SUCCESS",
            "rows": row_count,
            "duration": elapsed,
        }

    finally:

        try:

            spark.catalog.dropTempView(
                view_name
            )

        except Exception:  # noqa: BLE001
            print(f"Failed to drop view = {view_name}")


# ============================================================
# 13. DATA QUALITY VALIDATION
# ============================================================

def validate_unique_keys(
    df: DataFrame,
    table_name: str,
    keys: list[str],
) -> None:

    print(
        f"[VALIDATE UNIQUE] "
        f"{table_name} | {keys}"
    )

    duplicate_count = (
        df
        .groupBy(*keys)
        .count()
        .filter(
            F.col("count") > 1
        )
        .limit(1)
        .count()
    )

    if duplicate_count > 0:

        raise ValueError(
            f"Duplicate keys found in "
            f"{table_name}: {keys}"
        )


def validate_not_null_keys(
    df: DataFrame,
    table_name: str,
    keys: list[str],
) -> None:

    for key in keys:

        null_count = (
            df
            .filter(
                F.col(key).isNull()
            )
            .limit(1)
            .count()
        )

        if null_count > 0:

            raise ValueError(
                f"NULL key detected in "
                f"{table_name}: {key}"
            )


def validate_foreign_key(
    fact_df: DataFrame,
    dimension_df: DataFrame,
    fact_key: str,
    dimension_key: str,
    fact_name: str,
    dimension_name: str,
) -> None:
    """
    Validate that every non-null fact FK exists in
    the corresponding dimension.
    """

    missing_count = (
        fact_df
        .filter(
            F.col(fact_key).isNotNull()
        )
        .select(
            F.col(fact_key).alias("__fk")
        )
        .distinct()
        .join(
            dimension_df
            .select(
                F.col(dimension_key).alias(
                    "__dim_key"
                )
            )
            .distinct(),
            F.col("__fk")
            == F.col("__dim_key"),
            "left_anti",
        )
        .limit(1)
        .count()
    )

    if missing_count > 0:

        raise ValueError(
            f"Referential integrity failure: "
            f"{fact_name}.{fact_key} -> "
            f"{dimension_name}.{dimension_key}"
        )


# ============================================================
# 14. LOAD METADATA
# ============================================================

def add_load_metadata(
    df: DataFrame,
) -> DataFrame:

    return (
        df
        .withColumn(
            "etl_timestamp",
            F.lit(
                RUN_TIMESTAMP_ISO
            ).cast("timestamp"),
        )
    )


# ============================================================
# 15. SCD TYPE 2 ENGINE
# ============================================================

SCD2_HASH_SEPARATOR = "\x1f"
SCD2_NULL_TOKEN = "<NULL>"


def scd2_ts(value: str):
    """
    Timestamp literal column.
    """
    return F.lit(value).cast("timestamp")


def scd2_row_hash(
    columns: list[str],
):
    """
    sha2 over the tracked columns.

    NULLs are replaced by a token so that NULL -> value and
    value -> NULL are both detected as changes.
    """

    return F.sha2(
        F.concat_ws(
            SCD2_HASH_SEPARATOR,
            *[
                F.coalesce(
                    F.col(column).cast("string"),
                    F.lit(SCD2_NULL_TOKEN),
                )
                for column in columns
            ],
        ),
        256,
    )


def migrate_type1_dimension_to_scd2(
    full_table: str,
    natural_key: str,
    tracked_columns: list[str],
) -> None:
    """
    One-off, in-place upgrade of an existing Type 1 dimension.

    Adds the SCD2 columns and back-fills every existing row as the
    single current version:

        effective_from = SCD2_LOW_DATE
        effective_to   = SCD2_HIGH_DATE
        is_current     = true

    Existing surrogate keys are preserved, so facts keep resolving.
    Does nothing when the table is already SCD Type 2.
    """

    existing_columns = spark.table(
        full_table
    ).columns

    present = [
        column
        for column in SCD2_COLUMNS
        if column in existing_columns
    ]

    if len(present) == len(SCD2_COLUMNS):

        return

    if present:

        raise ValueError(
            f"{full_table} has only some SCD2 columns: "
            f"{present}. Fix the table manually."
        )

    missing_tracked = [
        column
        for column in tracked_columns
        if column not in existing_columns
    ]

    if missing_tracked:

        raise ValueError(
            f"{full_table} is missing tracked columns: "
            f"{missing_tracked}"
        )

    print(
        f"[SCD2 MIGRATE] {full_table}: "
        f"adding SCD2 columns and back-filling current rows"
    )

    spark.sql(
        f"""
        ALTER TABLE {full_table}
        ADD COLUMNS (
            effective_from TIMESTAMP,
            effective_to TIMESTAMP,
            is_current BOOLEAN,
            row_hash STRING
        )
        """
    )

    backfill_view = (
        f"scd2_backfill_{full_table}"
        .replace(".", "_")
        .replace("-", "_")
    )

    backfill_df = (
        spark.table(full_table)
        .select(
            F.col(natural_key),
            scd2_row_hash(
                tracked_columns
            ).alias("__row_hash"),
        )
    )

    backfill_df.cache()

    backfill_df.count()

    backfill_df.createOrReplaceTempView(
        backfill_view
    )

    try:

        spark.sql(
            f"""
            MERGE INTO {full_table} t
            USING {backfill_view} s
            ON t.`{natural_key}` = s.`{natural_key}`
            WHEN MATCHED THEN UPDATE SET
                t.`effective_from` =
                    CAST('{SCD2_LOW_DATE}' AS TIMESTAMP),
                t.`effective_to` =
                    CAST('{SCD2_HIGH_DATE}' AS TIMESTAMP),
                t.`is_current` = true,
                t.`row_hash` = s.`__row_hash`
            """
        )

    finally:

        backfill_df.unpersist()

        try:

            spark.catalog.dropTempView(
                backfill_view
            )

        except Exception:  # noqa: BLE001
            print(f"Failed to drop view = {backfill_view}")


def scd2_merge(
    df: DataFrame,
    table_name: str,
    natural_key: str,
    surrogate_key: str,
    tracked_columns: list[str],
    partition_cols: list[str] | None = None,
) -> dict[str, Any]:
    """
    Load a dimension as SCD Type 2.

    Per natural key, compared with the CURRENT version in Gold:

        not present          -> insert first version
                                (effective_from = SCD2_LOW_DATE)

        tracked attributes   -> close current version
        changed                 (effective_to = run time,
                                 is_current = false) and insert a
                                new version
                                (effective_from = run time)

        unchanged            -> nothing

    Members that disappear from Silver are retained as-is (their
    current version stays open), matching the previous Type 1
    behavior for dimensions.

    The source frame must NOT contain the surrogate key or the SCD2
    columns; they are generated here.

    Close and insert happen in ONE Iceberg MERGE (atomic). The staged
    source holds two kinds of rows:

        CLOSE  : __merge_key = natural key  -> matches the open row
        INSERT : __merge_key = NULL         -> never matches, inserted
    """

    start_time = time.time()

    full_table = gold_table(
        table_name
    )

    print(
        "\n"
        "----------------------------------------------------"
    )

    print(
        f"[SCD2] {full_table}"
    )

    print(
        f"[SCD2 KEYS] natural={natural_key} | "
        f"surrogate={surrogate_key}"
    )

    print(
        f"[SCD2 TRACKED] {tracked_columns}"
    )

    # --------------------------------------------------------
    # Validate input
    # --------------------------------------------------------

    missing_columns = [
        column
        for column in [natural_key, *tracked_columns]
        if column not in df.columns
    ]

    if missing_columns:

        raise ValueError(
            f"{table_name} missing columns: "
            f"{missing_columns}"
        )

    reserved_columns = [
        column
        for column in [surrogate_key, *SCD2_COLUMNS]
        if column in df.columns
    ]

    if reserved_columns:

        raise ValueError(
            f"{table_name}: source frame must not contain "
            f"{reserved_columns}; they are generated by scd2_merge."
        )

    validate_not_null_keys(
        df,
        table_name,
        [natural_key],
    )

    validate_unique_keys(
        df,
        table_name,
        [natural_key],
    )

    # --------------------------------------------------------
    # Target layout
    # --------------------------------------------------------

    business_columns = df.columns

    target_columns = [
        surrogate_key,
        *business_columns,
        *SCD2_COLUMNS,
    ]

    hashed = df.withColumn(
        "row_hash",
        scd2_row_hash(
            tracked_columns
        ),
    )

    template = (
        hashed
        .withColumn(
            surrogate_key,
            F.lit(None).cast("long"),
        )
        .withColumn(
            "effective_from",
            F.lit(None).cast("timestamp"),
        )
        .withColumn(
            "effective_to",
            F.lit(None).cast("timestamp"),
        )
        .withColumn(
            "is_current",
            F.lit(None).cast("boolean"),
        )
        .select(*target_columns)
    )

    # --------------------------------------------------------
    # Create table / upgrade an existing Type 1 table
    # --------------------------------------------------------

    create_iceberg_table_if_not_exists(
        df=template,
        table_name=table_name,
        partition_cols=partition_cols,
    )

    migrate_type1_dimension_to_scd2(
        full_table,
        natural_key,
        tracked_columns,
    )

    existing_columns = spark.table(
        full_table
    ).columns

    missing_in_target = [
        column
        for column in target_columns
        if column not in existing_columns
    ]

    if missing_in_target:

        raise ValueError(
            f"{full_table} is missing columns "
            f"{missing_in_target}. Add them with ALTER TABLE "
            f"before running the job."
        )

    # --------------------------------------------------------
    # Classify source rows against CURRENT versions
    # --------------------------------------------------------

    current_versions = (
        spark.table(full_table)
        .filter(
            F.col("is_current")
        )
        .select(
            F.col(natural_key).alias("__cur_key"),
            F.col("row_hash").alias("__cur_hash"),
        )
    )

    classified = (
        hashed
        .join(
            current_versions,
            hashed[natural_key]
            == F.col("__cur_key"),
            "left",
        )
        .withColumn(
            "__change_type",
            F.when(
                F.col("__cur_key").isNull(),
                F.lit("NEW"),
            )
            .when(
                ~F.col("row_hash").eqNullSafe(
                    F.col("__cur_hash")
                ),
                F.lit("CHANGED"),
            )
            .otherwise(
                F.lit("UNCHANGED")
            ),
        )
        .filter(
            F.col("__change_type")
            != "UNCHANGED"
        )
        .drop(
            "__cur_key",
            "__cur_hash",
        )
    )

    # --------------------------------------------------------
    # New surrogate keys: one per new VERSION
    # --------------------------------------------------------

    max_key_row = (
        spark.table(full_table)
        .agg(
            F.max(
                F.col(surrogate_key)
            ).alias("max_key")
        )
        .first()
    )

    max_key = (
        int(max_key_row["max_key"])
        if max_key_row
        and max_key_row["max_key"] is not None
        else 0
    )

    print(
        f"[SCD2] {table_name}: "
        f"existing max key = {max_key}"
    )

    keyed = (
        classified
        .withColumn(
            surrogate_key,
            (
                F.lit(max_key)
                + F.row_number().over(
                    Window.orderBy(
                        F.col(natural_key)
                    )
                )
            ).cast("long"),
        )
        .withColumn(
            "effective_from",
            F.when(
                F.col("__change_type") == "NEW",
                scd2_ts(SCD2_LOW_DATE),
            ).otherwise(
                scd2_ts(RUN_TIMESTAMP_ISO)
            ),
        )
        .withColumn(
            "effective_to",
            scd2_ts(SCD2_HIGH_DATE),
        )
        .withColumn(
            "is_current",
            F.lit(True),
        )
    )

    # Materialize once so the keys stay fixed while the MERGE reads
    # the staged rows (the MERGE also scans the target table).
    keyed.cache()

    view_name = (
        f"scd2_stage_{table_name}"
        .replace("-", "_")
        .replace(".", "_")
    )

    try:

        change_counts = {
            row["__change_type"]: row["count"]
            for row in (
                keyed
                .groupBy("__change_type")
                .count()
                .collect()
            )
        }

        new_members = change_counts.get(
            "NEW",
            0,
        )

        changed_members = change_counts.get(
            "CHANGED",
            0,
        )

        print(
            f"[SCD2] {table_name}: "
            f"new members={new_members} | "
            f"changed members={changed_members}"
        )

        if new_members + changed_members > 0:

            key_type = hashed.schema[
                natural_key
            ].dataType

            insert_rows = keyed.select(
                F.lit(None).cast(
                    key_type
                ).alias("__merge_key"),
                F.lit("INSERT").alias(
                    "__scd_action"
                ),
                *[
                    F.col(column)
                    for column in target_columns
                ],
            )

            close_rows = (
                keyed
                .filter(
                    F.col("__change_type")
                    == "CHANGED"
                )
                .select(
                    F.col(natural_key).alias(
                        "__merge_key"
                    ),
                    F.lit("CLOSE").alias(
                        "__scd_action"
                    ),
                    *[
                        F.col(column)
                        for column in target_columns
                    ],
                )
            )

            insert_rows.unionByName(
                close_rows
            ).createOrReplaceTempView(
                view_name
            )

            insert_columns = ", ".join(
                f"`{column}`"
                for column in target_columns
            )

            insert_values = ", ".join(
                f"s.`{column}`"
                for column in target_columns
            )

            close_set = [
                "t.`is_current` = false",
                "t.`effective_to` = s.`effective_from`",
            ]

            if "etl_timestamp" in target_columns:

                close_set.append(
                    "t.`etl_timestamp` = s.`etl_timestamp`"
                )

            close_set_sql = ", ".join(
                close_set
            )

            merge_sql = f"""
                MERGE INTO {full_table} t
                USING {view_name} s
                ON t.`{natural_key}` = s.`__merge_key`
                   AND t.`is_current` = true

                WHEN MATCHED
                     AND s.`__scd_action` = 'CLOSE'
                THEN UPDATE SET {close_set_sql}

                WHEN NOT MATCHED
                     AND s.`__scd_action` = 'INSERT'
                THEN INSERT ({insert_columns})
                     VALUES ({insert_values})
            """

            print(
                f"[SCD2 MERGE] {full_table}"
            )

            spark.sql(
                merge_sql
            )

        total_versions = spark.table(
            full_table
        ).count()

        current_members = (
            spark.table(full_table)
            .filter(
                F.col("is_current")
            )
            .count()
        )

        elapsed = round(
            time.time() - start_time,
            2,
        )

        print(
            f"[SUCCESS] {table_name} | "
            f"current members={current_members} | "
            f"total versions={total_versions} | "
            f"duration={elapsed}s"
        )

        return {
            "table": table_name,
            "status": "SUCCESS",
            "rows": current_members,
            "new_members": new_members,
            "new_versions": changed_members,
            "total_versions": total_versions,
            "duration": elapsed,
        }

    finally:

        keyed.unpersist()

        try:

            spark.catalog.dropTempView(
                view_name
            )

        except Exception:  # noqa: BLE001
            print(f"Failed to drop view = {view_name}")


def validate_scd2_integrity(
    df: DataFrame,
    table_name: str,
    natural_key: str,
    surrogate_key: str,
) -> None:
    """
    Validate the version history of an SCD Type 2 dimension:

      - surrogate key unique, mandatory columns not NULL
      - exactly one current version per natural key
      - is_current agrees with effective_to = SCD2_HIGH_DATE
      - versions of a member are contiguous and do not overlap
    """

    print(
        f"[VALIDATE SCD2] {table_name}"
    )

    validate_not_null_keys(
        df,
        table_name,
        [
            surrogate_key,
            natural_key,
            "effective_from",
            "effective_to",
            "is_current",
        ],
    )

    validate_unique_keys(
        df,
        table_name,
        [surrogate_key],
    )

    bad_current = (
        df
        .groupBy(natural_key)
        .agg(
            F.sum(
                F.when(
                    F.col("is_current"),
                    1,
                ).otherwise(0)
            ).alias("current_versions")
        )
        .filter(
            F.col("current_versions") != 1
        )
        .limit(1)
        .count()
    )

    if bad_current > 0:

        raise ValueError(
            f"{table_name}: every {natural_key} must have "
            f"exactly one current version."
        )

    inconsistent_flag = (
        df
        .filter(
            F.col("is_current")
            != (
                F.col("effective_to")
                == scd2_ts(SCD2_HIGH_DATE)
            )
        )
        .limit(1)
        .count()
    )

    if inconsistent_flag > 0:

        raise ValueError(
            f"{table_name}: is_current disagrees with "
            f"effective_to."
        )

    version_window = Window.partitionBy(
        natural_key
    ).orderBy("effective_from")

    broken_history = (
        df
        .withColumn(
            "__next_from",
            F.lead(
                "effective_from"
            ).over(version_window),
        )
        .filter(
            F.col("__next_from").isNotNull()
            & (
                F.col("__next_from")
                != F.col("effective_to")
            )
        )
        .limit(1)
        .count()
    )

    if broken_history > 0:

        raise ValueError(
            f"{table_name}: overlapping or non-contiguous "
            f"versions detected for {natural_key}."
        )


def join_scd2_as_of(
    fact_df: DataFrame,
    lookup_df: DataFrame,
    natural_key: str,
    surrogate_key: str,
    event_ts_column: str,
    carry_columns: list[str] | None = None,
) -> DataFrame:
    """
    Point-in-time lookup.

    Attaches the surrogate key of the dimension version that was
    valid at the fact's event time:

        effective_from <= event_time < effective_to

    A fact without an event time resolves to the current version.
    carry_columns are extra dimension columns copied from the
    matched version (for example a category key).
    """

    carry_columns = carry_columns or []

    lookup = lookup_df.select(
        F.col(natural_key).alias("__scd_nk"),
        F.col(surrogate_key),
        *[
            F.col(column)
            for column in carry_columns
        ],
        F.col("effective_from").alias("__scd_from"),
        F.col("effective_to").alias("__scd_to"),
    )

    event_ts = F.coalesce(
        F.col(event_ts_column),
        scd2_ts(RUN_TIMESTAMP_ISO),
    )

    return (
        fact_df
        .join(
            lookup,
            (
                F.col(natural_key)
                == F.col("__scd_nk")
            )
            & (
                event_ts
                >= F.col("__scd_from")
            )
            & (
                event_ts
                < F.col("__scd_to")
            ),
            "left",
        )
        .drop(
            "__scd_nk",
            "__scd_from",
            "__scd_to",
        )
    )


# ============================================================
# 16. READ SILVER
# ============================================================

# Primary keys of the Silver tables. Mirrors
# TABLE_CONFIGS[<table>]["primary_key"] in the Silver job.
#
# marketing_qualified_leads and closed_deals are NOT produced by the
# Silver job in iceberg-silver-ecommerce-transformations.py, so their
# key (mql_id) is an assumption - adjust if your Silver DDL differs.
SILVER_PRIMARY_KEYS = {
    "orders": ["order_id"],
    "order_items": ["order_id", "order_item_id"],
    "order_payments": ["order_id", "payment_sequential"],
    "customers": ["customer_id"],
    "sellers": ["seller_id"],
    "products": ["product_id"],
    "product_category_name_translation": ["product_category_name"],
    "marketing_qualified_leads": ["mql_id"],
    "closed_deals": ["mql_id"],
}

# Metadata columns the Silver job stamps on every row. Newest first:
#   _run_ts          Silver run that last wrote the row ('YYYY-MM-DD HH:MM:SS')
#   _ingestion_date  date of that run ('YYYY-MM-DD')
#   _source_file     bronze file the row came from (tie-breaker)
SILVER_RECENCY_COLUMNS = [
    "_run_ts",
    "_ingestion_date",
    "_source_file",
]


def dedupe_latest_by_pk(
    df: DataFrame,
    pk_cols: list[str],
    table_name: str,
) -> DataFrame:
    """
    Keep only the latest Silver record per primary key.

    Silver MERGEs on its primary key, so duplicates should not exist,
    but Gold must not depend on that: a plain dropDuplicates(pk) keeps
    an ARBITRARY row, this keeps the most recently written one.

    Rows with a NULL in any PK column are passed through untouched so
    the existing NULL-key validations in Gold still fail loudly.
    """

    missing_pk_cols = [
        pk
        for pk in pk_cols
        if pk not in df.columns
    ]

    if missing_pk_cols:

        raise ValueError(
            f"{table_name}: missing primary-key columns "
            f"{missing_pk_cols} in Silver."
        )

    order_cols = [
        column
        for column in SILVER_RECENCY_COLUMNS
        if column in df.columns
    ]

    if not order_cols:

        print(
            f"[DEDUPE] {table_name}: no recency columns found; "
            f"falling back to dropDuplicates({pk_cols})"
        )

        return df.dropDuplicates(
            pk_cols
        )

    pk_not_null = F.lit(True)

    for pk in pk_cols:

        pk_not_null = (
            pk_not_null
            & F.col(pk).isNotNull()
        )

    latest_first = Window.partitionBy(
        *pk_cols
    ).orderBy(
        *[
            F.col(column).desc_nulls_last()
            for column in order_cols
        ]
    )

    latest_df = (
        df
        .filter(pk_not_null)
        .withColumn(
            "__rn",
            F.row_number().over(latest_first),
        )
        .filter(
            F.col("__rn") == 1
        )
        .drop("__rn")
    )

    return latest_df.unionByName(
        df.filter(~pk_not_null)
    )


def read_silver(
    table_name: str,
) -> DataFrame:
    """
    Read a Silver table, keeping the latest record per primary key.
    """

    full_table = silver_table(
        table_name
    )

    print(
        f"[READ SILVER] {full_table}"
    )

    df = spark.table(
        full_table
    )

    pk_cols = SILVER_PRIMARY_KEYS.get(
        table_name
    )

    if not pk_cols:

        return df

    return dedupe_latest_by_pk(
        df,
        pk_cols,
        table_name,
    )


# ============================================================
# 17. READ ALL SILVER TABLES
# ============================================================

orders_df = read_silver("orders")

items_df = read_silver(
    "order_items"
)

payments_df = read_silver(
    "order_payments"
)

customers_df = read_silver(
    "customers"
)

sellers_df = read_silver(
    "sellers"
)

products_df = read_silver(
    "products"
)

category_translation_df = read_silver(
    "product_category_name_translation"
)

mql_df = read_silver(
    "marketing_qualified_leads"
)

closed_deals_df = read_silver(
    "closed_deals"
)


# ============================================================
# 18. STANDARDIZE ORDER DATES
# ============================================================

orders_df = (
    orders_df
    .withColumn(
        "order_purchase_timestamp",
        F.to_timestamp(
            "order_purchase_timestamp"
        ),
    )
    .withColumn(
        "order_approved_at",
        F.to_timestamp(
            "order_approved_at"
        ),
    )
    .withColumn(
        "order_delivered_carrier_date",
        F.to_timestamp(
            "order_delivered_carrier_date"
        ),
    )
    .withColumn(
        "order_delivered_customer_date",
        F.to_timestamp(
            "order_delivered_customer_date"
        ),
    )
    .withColumn(
        "order_estimated_delivery_date",
        F.to_timestamp(
            "order_estimated_delivery_date"
        ),
    )
)


# ============================================================
# 19. STANDARDIZE FUNNEL DATES
# ============================================================

mql_df = (
    mql_df
    .withColumn(
        "first_contact_date",
        F.to_timestamp(
            "first_contact_date"
        ),
    )
)


closed_deals_df = (
    closed_deals_df
    .withColumn(
        "won_date",
        F.to_timestamp(
            "won_date"
        ),
    )
)


# ============================================================
# 20. CHECKPOINT INITIALIZATION
# ============================================================

checkpoint_mgr = ContentCheckpointManager(
    CHECKPOINT_BUCKET,
    CHECKPOINT_KEY,
)

previous_checkpoint = (
    checkpoint_mgr.load_state()
)

if previous_checkpoint:

    previous_snapshots = (
        previous_checkpoint.get(
            "source_snapshots",
            {},
        )
    )

else:

    previous_snapshots = {}


# ============================================================
# 21. SOURCE SNAPSHOTS
# ============================================================

current_snapshots = (
    get_current_source_snapshots()
)


# ============================================================
# 22. CHANGE DETECTION
# ============================================================

changed_sources = find_changed_sources(
    current_snapshots,
    previous_snapshots,
)


# ============================================================
# 23. NO SOURCE CHANGES
# ============================================================

if not changed_sources:

    print(
        "\n"
        "====================================================\n"
        "NO SILVER CHANGES DETECTED\n"
        "===================================================="
    )

    print(
        "Gold dimensional model is already current."
    )

    job.commit()


# ============================================================
# 24. EXECUTION SUMMARY
# ============================================================

print(
    "\n"
    "====================================================\n"
    "GOLD DIMENSIONAL MODEL EXECUTION\n"
    "===================================================="
)

print(
    f"Changed Silver sources : "
    f"{len(changed_sources)}"
)

print(
    f"Gold dimensions       : "
    f"{len(DIMENSION_TABLES)}"
)

print(
    f"Gold facts             : "
    f"{len(FACT_TABLES)}"
)

print(
    f"Total Gold tables      : "
    f"{len(ALL_GOLD_TABLES)}"
)

print(
    "\nChanged sources:"
)

for source in sorted(
    changed_sources
):

    print(
        f"  - {source}"
    )


# ============================================================
# 25. DIM DATE
# ============================================================

print(
    "\n"
    "====================================================\n"
    "BUILDING DIM_DATE\n"
    "===================================================="
)

all_date_columns = [

    orders_df.select(
        F.to_date(
            "order_purchase_timestamp"
        ).alias("date")
    ),

    orders_df.select(
        F.to_date(
            "order_approved_at"
        ).alias("date")
    ),

    orders_df.select(
        F.to_date(
            "order_delivered_carrier_date"
        ).alias("date")
    ),

    orders_df.select(
        F.to_date(
            "order_delivered_customer_date"
        ).alias("date")
    ),

    orders_df.select(
        F.to_date(
            "order_estimated_delivery_date"
        ).alias("date")
    ),

    mql_df.select(
        F.to_date(
            "first_contact_date"
        ).alias("date")
    ),

    closed_deals_df.select(
        F.to_date(
            "won_date"
        ).alias("date")
    ),
]


date_spine = all_date_columns[0]

for date_df in all_date_columns[1:]:

    date_spine = date_spine.unionByName(
        date_df
    )


date_spine = (
    date_spine
    .filter(
        F.col("date").isNotNull()
    )
    .distinct()
)


min_date = (
    date_spine
    .agg(
        F.min("date")
    )
    .collect()[0][0]
)


max_date = (
    date_spine
    .agg(
        F.max("date")
    )
    .collect()[0][0]
)


if min_date is None or max_date is None:

    raise ValueError(
        "Unable to build dim_date: "
        "no valid source dates found."
    )


min_date = min_date.replace(
    year=min_date.year - 1
)

max_date = max_date.replace(
    year=max_date.year + 1
)


date_range = (
    spark.range(
        0,
        (
            max_date - min_date
        ).days + 1,
    )
    .withColumn(
        "date",
        F.date_add(
            F.lit(min_date),
            F.col("id").cast("int"),
        ),
    )
    .drop("id")
)


dim_date = (
    date_range
    .withColumn(
        "date_key",
        F.date_format(
            "date",
            "yyyyMMdd",
        ).cast("int"),
    )
    .withColumn(
        "year",
        F.year("date"),
    )
    .withColumn(
        "quarter",
        F.quarter("date"),
    )
    .withColumn(
        "month",
        F.month("date"),
    )
    .withColumn(
        "month_name",
        F.date_format(
            "date",
            "MMMM",
        ),
    )
    .withColumn(
        "year_month",
        F.date_format(
            "date",
            "yyyy-MM",
        ),
    )
    .withColumn(
        "week_of_year",
        F.weekofyear("date"),
    )
    .withColumn(
        "day_of_month",
        F.dayofmonth("date"),
    )
    .withColumn(
        "day_of_week",
        F.dayofweek("date"),
    )
    .withColumn(
        "day_name",
        F.date_format(
            "date",
            "EEEE",
        ),
    )
    .withColumn(
        "is_weekend",
        F.when(
            F.dayofweek("date").isin(
                1,
                7,
            ),
            True,
        ).otherwise(False),
    )
    .select(
        "date_key",
        "date",
        "year",
        "quarter",
        "month",
        "month_name",
        "year_month",
        "week_of_year",
        "day_of_month",
        "day_of_week",
        "day_name",
        "is_weekend",
    )
)


# ============================================================
# 26. DIM CATEGORY
# ============================================================

print(
    "\n"
    "====================================================\n"
    "BUILDING DIM_CATEGORY\n"
    "===================================================="
)

dim_category_base = (
    products_df
    .select(
        "product_category_name"
    )
    .union(
        category_translation_df.select(
            "product_category_name"
        )
    )
    .filter(
        F.col(
            "product_category_name"
        ).isNotNull()
    )
    .distinct()
    .join(
        category_translation_df.select(
            "product_category_name",
            "product_category_name_english",
        ),
        "product_category_name",
        "left",
    )
)


dim_category = assign_persistent_surrogate_key(
    dim_category_base,
    "dim_category",
    "product_category_name",
    "category_key",
).select(
    "category_key",
    "product_category_name",
    "product_category_name_english",
)


# ============================================================
# 27. DIM CUSTOMER (SCD TYPE 2 SOURCE)
# ============================================================

print(
    "\n"
    "====================================================\n"
    "BUILDING DIM_CUSTOMER\n"
    "===================================================="
)

dim_customer_base = (
    customers_df
    .select(
        "customer_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state",
    )
    .filter(
        F.col("customer_id").isNotNull()
    )
    # One row per key already: read_silver() keeps the latest
    # Silver record per primary key.
)

# Surrogate key, SCD2 columns and row hash are generated by
# scd2_merge() when the dimension is loaded.


# ============================================================
# 28. DIM SELLER (SCD TYPE 2 SOURCE)
# ============================================================

print(
    "\n"
    "====================================================\n"
    "BUILDING DIM_SELLER\n"
    "===================================================="
)

dim_seller_base = (
    sellers_df
    .select(
        "seller_id",
        "seller_zip_code_prefix",
        "seller_city",
        "seller_state",
    )
    .filter(
        F.col("seller_id").isNotNull()
    )
    # One row per key already: read_silver() keeps the latest
    # Silver record per primary key.
)

# Surrogate key, SCD2 columns and row hash are generated by
# scd2_merge() when the dimension is loaded.


# ============================================================
# 29. DIM PRODUCT (SCD TYPE 2 SOURCE)
# ============================================================

print(
    "\n"
    "====================================================\n"
    "BUILDING DIM_PRODUCT\n"
    "===================================================="
)

dim_product_base = (
    products_df
    .join(
        dim_category.select(
            "category_key",
            "product_category_name",
        ),
        "product_category_name",
        "left",
    )
    .select(
        "product_id",
        "category_key",
        "product_category_name",
        "product_name_lenght",
        "product_description_lenght",
        "product_photos_qty",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm",
    )
    .filter(
        F.col("product_id").isNotNull()
    )
    # One row per key already: read_silver() keeps the latest
    # Silver record per primary key.
)

# Surrogate key, SCD2 columns and row hash are generated by
# scd2_merge() when the dimension is loaded.


# ============================================================
# 30. DIM PAYMENT TYPE
# ============================================================

print(
    "\n"
    "====================================================\n"
    "BUILDING DIM_PAYMENT_TYPE\n"
    "===================================================="
)

dim_payment_type_base = (
    payments_df
    .select(
        "payment_type"
    )
    .filter(
        F.col(
            "payment_type"
        ).isNotNull()
    )
    .distinct()
)


dim_payment_type = assign_persistent_surrogate_key(
    dim_payment_type_base,
    "dim_payment_type",
    "payment_type",
    "payment_type_key",
).select(
    "payment_type_key",
    "payment_type",
)


# ============================================================
# 31. DIM LEAD (SCD TYPE 2 SOURCE)
# ============================================================

print(
    "\n"
    "====================================================\n"
    "BUILDING DIM_LEAD\n"
    "===================================================="
)

dim_lead_base = (
    mql_df.alias("mql")
    .join(
        closed_deals_df.alias("deal"),
        on=F.col("mql.mql_id")
        == F.col("deal.mql_id"),
        how="left",
    )
    .select(
        F.col(
            "mql.mql_id"
        ).alias("mql_id"),

        F.col(
            "mql.origin"
        ).alias("origin"),

        F.col(
            "mql.landing_page_id"
        ).alias("landing_page_id"),

        F.col(
            "mql.first_contact_date"
        ).alias("first_contact_date"),

        F.col(
            "deal.lead_type"
        ).alias("lead_type"),

        F.col(
            "deal.lead_behaviour_profile"
        ).alias(
            "lead_behaviour_profile"
        ),

        F.col(
            "deal.business_segment"
        ).alias(
            "business_segment"
        ),

        F.col(
            "deal.business_type"
        ).alias(
            "business_type"
        ),

        F.col(
            "deal.declared_product_catalog_size"
        ).alias(
            "declared_product_catalog_size"
        ),

        F.col(
            "deal.declared_monthly_revenue"
        ).alias(
            "declared_monthly_revenue"
        ),
    )
    .filter(
        F.col("mql_id").isNotNull()
    )
    # One row per key already: read_silver() keeps the latest
    # Silver record per primary key.
)

# Surrogate key, SCD2 columns and row hash are generated by
# scd2_merge() when the dimension is loaded.
dim_lead_base = (
    dim_lead_base
    .withColumn(
        "first_contact_date_key",
        F.date_format(
            F.to_date(
                "first_contact_date"
            ),
            "yyyyMMdd",
        ).cast("int"),
    )
)


# ============================================================
# 32. DIMENSION LOAD
# ============================================================

def handle_gold_failure(
    exc: Exception,
    stage: str,
) -> None:
    """
    Record a FAILED checkpoint. The source snapshots are NOT
    advanced, so the next run retries the same changes.
    """

    print(
        "\n"
        "====================================================\n"
        "GOLD DIMENSIONAL MODEL FAILED\n"
        "===================================================="
    )

    print(
        f"Stage: {stage}"
    )

    print(
        f"Error: {exc}"
    )

    checkpoint_mgr.save_state(
        previous_snapshots,
        "FAILED",
        {
            "error": str(exc),
            "stage": stage,
            "failed_at": RUN_TIMESTAMP_ISO,
            "changed_sources": sorted(
                changed_sources
            ),
            "gold_stats": gold_stats,
        },
    )


# --------------------------------------------------------
# Load metadata
# --------------------------------------------------------

dim_date = add_load_metadata(
    dim_date
)

dim_category = add_load_metadata(
    dim_category
)

dim_payment_type = add_load_metadata(
    dim_payment_type
)

dim_customer_base = add_load_metadata(
    dim_customer_base
)

dim_seller_base = add_load_metadata(
    dim_seller_base
)

dim_product_base = add_load_metadata(
    dim_product_base
)

dim_lead_base = add_load_metadata(
    dim_lead_base
)


# --------------------------------------------------------
# Type 1 / static dimension validation
# --------------------------------------------------------

validate_unique_keys(
    dim_date,
    "dim_date",
    ["date_key"],
)

validate_not_null_keys(
    dim_date,
    "dim_date",
    ["date_key"],
)

validate_unique_keys(
    dim_category,
    "dim_category",
    ["category_key"],
)

validate_unique_keys(
    dim_category,
    "dim_category",
    ["product_category_name"],
)

validate_unique_keys(
    dim_payment_type,
    "dim_payment_type",
    ["payment_type_key"],
)

validate_unique_keys(
    dim_payment_type,
    "dim_payment_type",
    ["payment_type"],
)


# --------------------------------------------------------
# Dimension configuration
#
# delete_missing=False is intentional: a member that disappears
# from Silver is retained in Gold.
# --------------------------------------------------------

DIM_TYPE1_CONFIG = [

    {
        "name": "dim_date",
        "df": dim_date,
        "keys": ["date_key"],
        "partitions": ["year", "month"],
        "delete_missing": False,
    },

    {
        "name": "dim_category",
        "df": dim_category,
        "keys": ["product_category_name"],
        "partitions": None,
        "delete_missing": False,
    },

    {
        "name": "dim_payment_type",
        "df": dim_payment_type,
        "keys": ["payment_type"],
        "partitions": None,
        "delete_missing": False,
    },
]

SCD2_SOURCE_FRAMES = {
    "dim_customer": dim_customer_base,
    "dim_seller": dim_seller_base,
    "dim_product": dim_product_base,
    "dim_lead": dim_lead_base,
}


# --------------------------------------------------------
# Write dimensions
# --------------------------------------------------------

gold_stats = {}

gold_start = time.time()

print(
    "\n"
    "====================================================\n"
    "LOADING DIMENSIONS\n"
    "===================================================="
)

try:

    for table_config in DIM_TYPE1_CONFIG:

        table_name = table_config["name"]

        print(
            f"\nPROCESSING GOLD TABLE (TYPE 1): "
            f"{table_name}"
        )

        gold_stats[
            table_name
        ] = iceberg_merge_sync(
            df=table_config["df"],
            table_name=table_name,
            merge_keys=table_config["keys"],
            partition_cols=table_config["partitions"],
            delete_missing=table_config[
                "delete_missing"
            ],
        )

    for table_name, spec in SCD2_DIMENSIONS.items():

        print(
            f"\nPROCESSING GOLD TABLE (SCD TYPE 2): "
            f"{table_name}"
        )

        gold_stats[
            table_name
        ] = scd2_merge(
            df=SCD2_SOURCE_FRAMES[table_name],
            table_name=table_name,
            natural_key=spec["natural_key"],
            surrogate_key=spec["surrogate_key"],
            tracked_columns=spec["tracked_columns"],
            partition_cols=spec["partitions"],
        )

except Exception as exc:

    handle_gold_failure(
        exc,
        "dimensions",
    )

    raise


# --------------------------------------------------------
# Re-read SCD Type 2 dimensions from Gold
#
# Facts must be keyed against the dimension versions that
# now exist in Gold (all versions, with effective dates).
# --------------------------------------------------------

dim_customer = spark.table(
    gold_table("dim_customer")
)

dim_seller = spark.table(
    gold_table("dim_seller")
)

dim_product = spark.table(
    gold_table("dim_product")
)

dim_lead = spark.table(
    gold_table("dim_lead")
)

for table_name, spec in SCD2_DIMENSIONS.items():

    validate_scd2_integrity(
        spark.table(
            gold_table(table_name)
        ),
        table_name,
        spec["natural_key"],
        spec["surrogate_key"],
    )


# ============================================================
# 33. LOOKUP MAPS
# ============================================================

# SCD Type 2 lookups keep the validity window so facts can be
# resolved AS OF their event time (see join_scd2_as_of).

customer_lookup = (
    dim_customer
    .select(
        "customer_id",
        "customer_key",
        "effective_from",
        "effective_to",
    )
)

product_lookup = (
    dim_product
    .select(
        "product_id",
        "product_key",
        "category_key",
        "effective_from",
        "effective_to",
    )
)

seller_lookup = (
    dim_seller
    .select(
        "seller_id",
        "seller_key",
        "effective_from",
        "effective_to",
    )
)

# Type 1 dimension: plain lookup.
payment_lookup = (
    dim_payment_type
    .select(
        "payment_type_key",
        "payment_type",
    )
)

# fact_marketing_funnel is an accumulating snapshot (one row per
# lead that is updated as the lead progresses), so it always points
# at the CURRENT lead version.
lead_lookup = (
    dim_lead
    .filter(
        F.col("is_current")
    )
    .select(
        "mql_key",
        "mql_id",
    )
)


# ============================================================
# 34. FACT ORDER ITEM
# ============================================================

print(
    "\n"
    "====================================================\n"
    "BUILDING FACT_ORDER_ITEM\n"
    "===================================================="
)

fact_order_item = (
    items_df
    .join(
        orders_df.select(
            "order_id",
            "customer_id",
            "order_status",
            "order_purchase_timestamp",
        ),
        "order_id",
        "left",
    )
    .transform(
        lambda d: join_scd2_as_of(
            d,
            customer_lookup,
            "customer_id",
            "customer_key",
            "order_purchase_timestamp",
        )
    )
    .transform(
        lambda d: join_scd2_as_of(
            d,
            product_lookup,
            "product_id",
            "product_key",
            "order_purchase_timestamp",
            carry_columns=["category_key"],
        )
    )
    .transform(
        lambda d: join_scd2_as_of(
            d,
            seller_lookup,
            "seller_id",
            "seller_key",
            "order_purchase_timestamp",
        )
    )
    .withColumn(
        "order_date_key",
        F.date_format(
            F.to_date(
                "order_purchase_timestamp"
            ),
            "yyyyMMdd",
        ).cast("int"),
    )
    .withColumn(
        "item_revenue",
        F.col("price"),
    )
    .withColumn(
        "item_total_value",
        F.col("price")
        + F.col("freight_value"),
    )
    .select(
        "order_id",
        "order_item_id",
        "product_id",
        "product_key",
        "category_key",
        "seller_id",
        "seller_key",
        "customer_id",
        "customer_key",
        "order_date_key",
        "order_status",
        "shipping_limit_date",
        "price",
        "freight_value",
        "item_revenue",
        "item_total_value",
    )
)


# ============================================================
# 35. FACT PAYMENT
# ============================================================

print(
    "\n"
    "====================================================\n"
    "BUILDING FACT_PAYMENT\n"
    "===================================================="
)

fact_payment = (
    payments_df
    .join(
        orders_df.select(
            "order_id",
            "customer_id",
            "order_purchase_timestamp",
        ),
        "order_id",
        "left",
    )
    .transform(
        lambda d: join_scd2_as_of(
            d,
            customer_lookup,
            "customer_id",
            "customer_key",
            "order_purchase_timestamp",
        )
    )
    .join(
        payment_lookup,
        "payment_type",
        "left",
    )
    .withColumn(
        "order_date_key",
        F.date_format(
            F.to_date(
                "order_purchase_timestamp"
            ),
            "yyyyMMdd",
        ).cast("int"),
    )
    .select(
        "order_id",
        "customer_id",
        "customer_key",
        "order_date_key",
        "payment_sequential",
        "payment_type_key",
        "payment_type",
        "payment_installments",
        "payment_value",
    )
)


# ============================================================
# 36. FACT DELIVERY
# ============================================================

print(
    "\n"
    "====================================================\n"
    "BUILDING FACT_DELIVERY\n"
    "===================================================="
)

fact_delivery = (
    orders_df
    .transform(
        lambda d: join_scd2_as_of(
            d,
            customer_lookup,
            "customer_id",
            "customer_key",
            "order_purchase_timestamp",
        )
    )
    .withColumn(
        "order_date_key",
        F.date_format(
            F.to_date(
                "order_purchase_timestamp"
            ),
            "yyyyMMdd",
        ).cast("int"),
    )
    .withColumn(
        "approved_date_key",
        F.date_format(
            F.to_date(
                "order_approved_at"
            ),
            "yyyyMMdd",
        ).cast("int"),
    )
    .withColumn(
        "carrier_date_key",
        F.date_format(
            F.to_date(
                "order_delivered_carrier_date"
            ),
            "yyyyMMdd",
        ).cast("int"),
    )
    .withColumn(
        "delivered_date_key",
        F.date_format(
            F.to_date(
                "order_delivered_customer_date"
            ),
            "yyyyMMdd",
        ).cast("int"),
    )
    .withColumn(
        "estimated_delivery_date_key",
        F.date_format(
            F.to_date(
                "order_estimated_delivery_date"
            ),
            "yyyyMMdd",
        ).cast("int"),
    )
    .withColumn(
        "org_to_carrier_days",
        F.datediff(
            "order_delivered_carrier_date",
            "order_approved_at",
        ),
    )
    .withColumn(
        "carrier_to_customer_days",
        F.datediff(
            "order_delivered_customer_date",
            "order_delivered_carrier_date",
        ),
    )
    .withColumn(
        "actual_delivery_days",
        F.datediff(
            "order_delivered_customer_date",
            "order_purchase_timestamp",
        ),
    )
    .withColumn(
        "delivery_delay_days",
        F.datediff(
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
        ),
    )
    .withColumn(
        "is_delivered",
        F.when(
            F.col(
                "order_delivered_customer_date"
            ).isNotNull(),
            True,
        ).otherwise(False),
    )
    .withColumn(
        "is_late",
        F.when(
            F.col(
                "order_delivered_customer_date"
            ).isNotNull()
            & F.col(
                "order_estimated_delivery_date"
            ).isNotNull()
            & (
                F.col(
                    "order_delivered_customer_date"
                )
                > F.col(
                    "order_estimated_delivery_date"
                )
            ),
            True,
        ).otherwise(False),
    )
    .withColumn(
        "is_within_sla",
        F.when(
            F.col(
                "order_delivered_customer_date"
            ).isNotNull()
            & F.col(
                "order_estimated_delivery_date"
            ).isNotNull()
            & (
                F.col(
                    "order_delivered_customer_date"
                )
                <= F.col(
                    "order_estimated_delivery_date"
                )
            ),
            True,
        ).otherwise(False),
    )
    .select(
        "order_id",
        "customer_id",
        "customer_key",
        "order_date_key",
        "approved_date_key",
        "carrier_date_key",
        "delivered_date_key",
        "estimated_delivery_date_key",
        "order_status",
        "org_to_carrier_days",
        "carrier_to_customer_days",
        "actual_delivery_days",
        "delivery_delay_days",
        "is_delivered",
        "is_late",
        "is_within_sla",
    )
)


# ============================================================
# 37. ORDER-LEVEL AGGREGATIONS
# ============================================================

item_order_agg = (
    fact_order_item
    .groupBy(
        "order_id"
    )
    .agg(
        F.count(
            "order_item_id"
        ).alias(
            "item_count"
        ),

        F.countDistinct(
            "product_id"
        ).alias(
            "unique_product_count"
        ),

        F.countDistinct(
            "seller_id"
        ).alias(
            "unique_seller_count"
        ),

        F.sum(
            "price"
        ).alias(
            "total_item_value"
        ),

        F.sum(
            "freight_value"
        ).alias(
            "total_freight_value"
        ),

        F.sum(
            "item_total_value"
        ).alias(
            "total_order_item_value"
        ),
    )
)


payment_order_agg = (
    fact_payment
    .groupBy(
        "order_id"
    )
    .agg(
        F.sum(
            "payment_value"
        ).alias(
            "total_payment_value"
        ),

        F.countDistinct(
            "payment_type"
        ).alias(
            "payment_method_count"
        ),

        F.sum(
            "payment_installments"
        ).alias(
            "total_installments"
        ),
    )
)


# ============================================================
# 38. FACT ORDER
# ============================================================

print(
    "\n"
    "====================================================\n"
    "BUILDING FACT_ORDER\n"
    "===================================================="
)

fact_order = (
    orders_df
    .transform(
        lambda d: join_scd2_as_of(
            d,
            customer_lookup,
            "customer_id",
            "customer_key",
            "order_purchase_timestamp",
        )
    )
    .join(
        item_order_agg,
        "order_id",
        "left",
    )
    .join(
        payment_order_agg,
        "order_id",
        "left",
    )
    .join(
        fact_delivery.select(
            "order_id",
            "order_date_key",
            "approved_date_key",
            "carrier_date_key",
            "delivered_date_key",
            "estimated_delivery_date_key",
            "org_to_carrier_days",
            "carrier_to_customer_days",
            "actual_delivery_days",
            "delivery_delay_days",
            "is_delivered",
            "is_late",
            "is_within_sla",
        ),
        "order_id",
        "left",
    )
    .withColumn(
        "order_year",
        F.year(
            "order_purchase_timestamp"
        ),
    )
    .withColumn(
        "order_month",
        F.month(
            "order_purchase_timestamp"
        ),
    )
    .withColumn(
        "order_date",
        F.to_date(
            "order_purchase_timestamp"
        ),
    )
    .select(
        "order_id",
        "customer_id",
        "customer_key",

        "order_date_key",
        "approved_date_key",
        "carrier_date_key",
        "delivered_date_key",
        "estimated_delivery_date_key",

        "order_status",

        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",

        "order_date",
        "order_year",
        "order_month",

        "item_count",
        "unique_product_count",
        "unique_seller_count",

        "total_item_value",
        "total_freight_value",
        "total_order_item_value",

        "total_payment_value",
        "payment_method_count",
        "total_installments",

        "org_to_carrier_days",
        "carrier_to_customer_days",
        "actual_delivery_days",
        "delivery_delay_days",

        "is_delivered",
        "is_late",
        "is_within_sla",
    )
)


# ============================================================
# 39. FACT MARKETING FUNNEL
# ============================================================

print(
    "\n"
    "====================================================\n"
    "BUILDING FACT_MARKETING_FUNNEL\n"
    "===================================================="
)

fact_marketing_funnel = (
    mql_df
    .join(
        closed_deals_df.select(
            "mql_id",
            "seller_id",
            "won_date",
            "lead_type",
            "lead_behaviour_profile",
            "business_segment",
            "business_type",
            "declared_product_catalog_size",
            "declared_monthly_revenue",
        ),
        "mql_id",
        "left",
    )
    .join(
        lead_lookup,
        "mql_id",
        "left",
    )
    .transform(
        lambda d: join_scd2_as_of(
            d,
            seller_lookup,
            "seller_id",
            "seller_key",
            "won_date",
        )
    )
    .withColumn(
        "lead_date_key",
        F.date_format(
            F.to_date(
                "first_contact_date"
            ),
            "yyyyMMdd",
        ).cast("int"),
    )
    .withColumn(
        "won_date_key",
        F.date_format(
            F.to_date(
                "won_date"
            ),
            "yyyyMMdd",
        ).cast("int"),
    )
    .withColumn(
        "is_converted",
        F.when(
            F.col(
                "won_date"
            ).isNotNull(),
            True,
        ).otherwise(False),
    )
    .withColumn(
        "days_to_conversion",
        F.datediff(
            F.to_date(
                "won_date"
            ),
            F.to_date(
                "first_contact_date"
            ),
        ),
    )
    .select(
        "mql_key",
        "mql_id",

        "seller_key",
        "seller_id",

        "lead_date_key",
        "won_date_key",

        "origin",
        "lead_type",
        "lead_behaviour_profile",
        "business_segment",
        "business_type",

        "declared_product_catalog_size",
        "declared_monthly_revenue",

        "first_contact_date",
        "won_date",

        "is_converted",
        "days_to_conversion",
    )
)


# ============================================================
# 40. FACT LOAD METADATA
# ============================================================

fact_order_item = add_load_metadata(
    fact_order_item
)

fact_payment = add_load_metadata(
    fact_payment
)

fact_delivery = add_load_metadata(
    fact_delivery
)

fact_order = add_load_metadata(
    fact_order
)

fact_marketing_funnel = add_load_metadata(
    fact_marketing_funnel
)


# ============================================================
# 41. FACT VALIDATION
# ============================================================

validate_unique_keys(
    fact_order,
    "fact_order",
    ["order_id"],
)

validate_not_null_keys(
    fact_order,
    "fact_order",
    ["order_id"],
)


validate_unique_keys(
    fact_order_item,
    "fact_order_item",
    [
        "order_id",
        "order_item_id",
    ],
)

validate_not_null_keys(
    fact_order_item,
    "fact_order_item",
    [
        "order_id",
        "order_item_id",
    ],
)


validate_unique_keys(
    fact_payment,
    "fact_payment",
    [
        "order_id",
        "payment_sequential",
    ],
)

validate_not_null_keys(
    fact_payment,
    "fact_payment",
    [
        "order_id",
        "payment_sequential",
    ],
)


validate_unique_keys(
    fact_delivery,
    "fact_delivery",
    ["order_id"],
)

validate_not_null_keys(
    fact_delivery,
    "fact_delivery",
    ["order_id"],
)


validate_unique_keys(
    fact_marketing_funnel,
    "fact_marketing_funnel",
    ["mql_id"],
)

validate_not_null_keys(
    fact_marketing_funnel,
    "fact_marketing_funnel",
    ["mql_id"],
)


# ============================================================
# 42. FOREIGN KEY VALIDATION
# ============================================================

print(
    "\n"
    "====================================================\n"
    "VALIDATING FOREIGN KEYS\n"
    "===================================================="
)


# fact_order
validate_foreign_key(
    fact_order,
    dim_customer,
    "customer_key",
    "customer_key",
    "fact_order",
    "dim_customer",
)


# fact_order_item
validate_foreign_key(
    fact_order_item,
    dim_customer,
    "customer_key",
    "customer_key",
    "fact_order_item",
    "dim_customer",
)

validate_foreign_key(
    fact_order_item,
    dim_product,
    "product_key",
    "product_key",
    "fact_order_item",
    "dim_product",
)

validate_foreign_key(
    fact_order_item,
    dim_category,
    "category_key",
    "category_key",
    "fact_order_item",
    "dim_category",
)

validate_foreign_key(
    fact_order_item,
    dim_seller,
    "seller_key",
    "seller_key",
    "fact_order_item",
    "dim_seller",
)


# fact_payment
validate_foreign_key(
    fact_payment,
    dim_customer,
    "customer_key",
    "customer_key",
    "fact_payment",
    "dim_customer",
)

validate_foreign_key(
    fact_payment,
    dim_payment_type,
    "payment_type_key",
    "payment_type_key",
    "fact_payment",
    "dim_payment_type",
)


# fact_delivery
validate_foreign_key(
    fact_delivery,
    dim_customer,
    "customer_key",
    "customer_key",
    "fact_delivery",
    "dim_customer",
)


# fact_marketing_funnel
validate_foreign_key(
    fact_marketing_funnel,
    dim_lead,
    "mql_key",
    "mql_key",
    "fact_marketing_funnel",
    "dim_lead",
)

validate_foreign_key(
    fact_marketing_funnel,
    dim_seller,
    "seller_key",
    "seller_key",
    "fact_marketing_funnel",
    "dim_seller",
)


# ============================================================
# 43. FACT TABLE CONFIGURATION
# ============================================================

FACT_TABLE_CONFIG = [

    # --------------------------------------------------------
    # Facts
    #
    # delete_missing=True because the source DataFrames
    # represent the complete current fact state.
    # --------------------------------------------------------

    {
        "name": "fact_order",
        "df": fact_order,
        "keys": ["order_id"],
        "partitions": [
            "order_year",
            "order_month",
        ],
        "delete_missing": True,
    },

    {
        "name": "fact_order_item",
        "df": fact_order_item,
        "keys": [
            "order_id",
            "order_item_id",
        ],
        "partitions": [
            "order_date_key"
        ],
        "delete_missing": True,
    },

    {
        "name": "fact_payment",
        "df": fact_payment,
        "keys": [
            "order_id",
            "payment_sequential",
        ],
        "partitions": [
            "order_date_key"
        ],
        "delete_missing": True,
    },

    {
        "name": "fact_delivery",
        "df": fact_delivery,
        "keys": ["order_id"],
        "partitions": [
            "order_date_key"
        ],
        "delete_missing": True,
    },

    {
        "name": "fact_marketing_funnel",
        "df": fact_marketing_funnel,
        "keys": ["mql_id"],
        "partitions": [
            "lead_date_key"
        ],
        "delete_missing": True,
    },
]

FACT_TABLE_CONFIG_NAMES = [
    config["name"]
    for config in FACT_TABLE_CONFIG
]


# ============================================================
# 44. WRITE FACT TABLES
# ============================================================

print(
    "\n"
    "====================================================\n"
    "LOADING FACTS\n"
    "===================================================="
)

try:

    for table_config in FACT_TABLE_CONFIG:

        table_name = table_config[
            "name"
        ]

        df = table_config[
            "df"
        ]

        keys = table_config[
            "keys"
        ]

        partitions = table_config[
            "partitions"
        ]

        delete_missing = table_config[
            "delete_missing"
        ]

        print(
            "\n"
            "===================================================="
        )

        print(
            f"PROCESSING GOLD TABLE: "
            f"{table_name}"
        )

        print(
            f"Business keys: {keys}"
        )

        print(
            f"Delete missing: {delete_missing}"
        )

        stats = iceberg_merge_sync(
            df=df,
            table_name=table_name,
            merge_keys=keys,
            partition_cols=partitions,
            delete_missing=delete_missing,
        )

        gold_stats[
            table_name
        ] = stats

except Exception as exc:

    handle_gold_failure(
        exc,
        "facts",
    )

    raise


# ============================================================
# 45. GOLD EXECUTION SUMMARY
# ============================================================

gold_elapsed = round(
    time.time() - gold_start,
    2,
)

print(
    "\n"
    "====================================================\n"
    "GOLD DIMENSIONAL MODEL SUMMARY\n"
    "===================================================="
)

print(
    f"Duration: {gold_elapsed}s"
)

print(
    "\nDimensions:"
)

for table_name in DIMENSION_TABLES:

    stats = gold_stats.get(
        table_name,
        {},
    )

    line = (
        f"  {table_name}: "
        f"{stats.get('rows', 0)} rows"
    )

    if table_name in SCD2_DIMENSIONS:

        line += (
            f" | SCD2: "
            f"{stats.get('new_members', 0)} new members, "
            f"{stats.get('new_versions', 0)} new versions, "
            f"{stats.get('total_versions', 0)} total versions"
        )

    print(line)


print(
    "\nFacts:"
)

for table_name in FACT_TABLE_CONFIG_NAMES:

    stats = gold_stats.get(
        table_name,
        {},
    )

    print(
        f"  {table_name}: "
        f"{stats.get('rows', 0)} rows"
    )


# ============================================================
# 46. SAVE SUCCESSFUL CHECKPOINT
# ============================================================

checkpoint_saved = (
    checkpoint_mgr.save_state(
        current_snapshots,
        "SUCCESS",
        {
            "run_timestamp": RUN_TIMESTAMP,
            "changed_sources": sorted(
                changed_sources
            ),
            "gold_tables_processed": (
                ALL_GOLD_TABLES
            ),
            "gold_stats": gold_stats,
            "duration_seconds": gold_elapsed,
        },
    )
)


if not checkpoint_saved:

    raise RuntimeError(
        "Gold processing succeeded, "
        "but checkpoint could not be saved."
    )


# ============================================================
# 47. GLUE COMMIT
# ============================================================

job.commit()


# ============================================================
# 48. FINAL LOG
# ============================================================

print(
    "\n"
    "====================================================\n"
    "GOLD DIMENSIONAL MODEL SUCCESSFUL\n"
    "===================================================="
)

print(
    f"Run timestamp : "
    f"{RUN_TIMESTAMP}"
)

print(
    f"Silver DB     : "
    f"{ICEBERG_CATALOG}.{SILVER_DATABASE}"
)

print(
    f"Gold DB       : "
    f"{ICEBERG_CATALOG}.{GOLD_DATABASE}"
)

print(
    f"Dimensions    : "
    f"{len(DIMENSION_TABLES)}"
)

print(
    f"Facts         : "
    f"{len(FACT_TABLES)}"
)

print(
    f"Total tables  : "
    f"{len(ALL_GOLD_TABLES)}"
)

print(
    f"Duration      : "
    f"{gold_elapsed}s"
)

print(
    "\nGold dimensional model completed successfully."
)
