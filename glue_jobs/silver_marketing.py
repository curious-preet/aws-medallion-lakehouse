import sys
from functools import reduce

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# ═══════════════════════════════════════════════════════════════════════════════
# SECTION 1 — INIT
# ═══════════════════════════════════════════════════════════════════════════════

args = getResolvedOptions(
    sys.argv,
    ["JOB_NAME"]
)

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)

job.init(
    args["JOB_NAME"],
    args
)


# ═══════════════════════════════════════════════════════════════════════════════
# SECTION 2 — PATHS / ICEBERG CONFIG
# ═══════════════════════════════════════════════════════════════════════════════

BRONZE_BASE = (
    "s3://dms-ecommerce-bronze/"
    "marketing_funnel/"
)

ERROR_BASE = (
    "s3://ecommerce-silver-bucket/"
    "iceberg/marketing_funnel_errors/"
)

ICEBERG_CATALOG = "glue_catalog"
ICEBERG_DATABASE = "silver"


def iceberg_table_name(table_name: str) -> str:

    return (
        f"{ICEBERG_CATALOG}."
        f"{ICEBERG_DATABASE}."
        f"{table_name}"
    )


# ═══════════════════════════════════════════════════════════════════════════════
# SECTION 3 — GENERAL HELPERS
# ═══════════════════════════════════════════════════════════════════════════════

def is_empty(df: DataFrame) -> bool:
    """
    Safely checks whether a DataFrame contains any rows.
    """

    return df.limit(1).count() == 0


def union_all(dfs):
    """
    Union DataFrames while allowing different schemas.
    """

    non_empty = [
        d
        for d in dfs
        if d is not None
        and len(d.columns) > 0
    ]

    if not non_empty:
        return None

    return reduce(
        lambda a, b:
            a.unionByName(
                b,
                allowMissingColumns=True
            ),
        non_empty
    )


def split_valid_invalid(
    df: DataFrame,
    condition,
    error_reason: str
):
    """
    Splits a DataFrame into valid and invalid records.

    Important:
    condition is also explicitly checked for NULL.

    A NULL condition is treated as invalid.
    """

    valid_condition = (
        F.coalesce(
            condition,
            F.lit(False)
        )
    )

    invalid_df = (
        df
        .filter(~valid_condition)
        .withColumn(
            "error_reason",
            F.lit(error_reason)
        )
    )

    valid_df = (
        df
        .filter(valid_condition)
    )

    return valid_df, invalid_df


# ═══════════════════════════════════════════════════════════════════════════════
# SECTION 4 — ICEBERG HELPERS
# ═══════════════════════════════════════════════════════════════════════════════

def ensure_iceberg_database():

    print(
        f"  [ICEBERG] Ensuring database "
        f"{ICEBERG_CATALOG}.{ICEBERG_DATABASE}"
    )

    spark.sql(
        f"""
        CREATE DATABASE IF NOT EXISTS
        {ICEBERG_CATALOG}.{ICEBERG_DATABASE}
        """
    )


def iceberg_table_exists(
    table_name: str
) -> bool:

    full_table = iceberg_table_name(
        table_name
    )

    return spark.catalog.tableExists(
        full_table
    )


def create_iceberg_table(
    df: DataFrame,
    table_name: str
):

    full_table = iceberg_table_name(
        table_name
    )

    print(
        f"  [ICEBERG] Creating table: "
        f"{full_table}"
    )

    (
        df.writeTo(full_table)
        .using("iceberg")
        .tableProperty(
            "format-version",
            "2"
        )
        .create()
    )

    print(
        f"  [ICEBERG] Created: "
        f"{full_table}"
    )


def build_merge_condition(
    primary_key_cols,
    target_alias="target",
    source_alias="source"
):

    conditions = []

    for col_name in primary_key_cols:

        conditions.append(
            f"{target_alias}.`{col_name}` = "
            f"{source_alias}.`{col_name}`"
        )

    return " AND ".join(
        conditions
    )


def write_iceberg_merge(
    df: DataFrame,
    table_name: str,
    primary_key_cols: list
):
    """
    Incremental UPSERT into Iceberg.

    Important behaviour:

    - Empty incremental batch:
        Do nothing and return successfully.

    - Table does not exist:
        Create it from the incremental batch.

    - Table exists:
        MERGE incremental records.

    - Duplicate source PKs:
        Remove them before MERGE.
    """

    full_table = iceberg_table_name(
        table_name
    )

    print(
        f"\n  [ICEBERG] Processing "
        f"{full_table}"
    )

    # -----------------------------------------------------------------------
    # EMPTY INCREMENTAL BATCH
    # -----------------------------------------------------------------------

    if is_empty(df):

        print(
            f"  [ICEBERG] No new clean records "
            f"for {table_name}."
        )

        return

    # -----------------------------------------------------------------------
    # ENSURE DATABASE
    # -----------------------------------------------------------------------

    ensure_iceberg_database()

    # -----------------------------------------------------------------------
    # ENSURE PRIMARY KEY COLUMNS EXIST
    # -----------------------------------------------------------------------

    missing_pk = [
        c
        for c in primary_key_cols
        if c not in df.columns
    ]

    if missing_pk:

        raise ValueError(
            f"Missing primary-key columns "
            f"for {table_name}: {missing_pk}"
        )

    # -----------------------------------------------------------------------
    # REMOVE DUPLICATE SOURCE PRIMARY KEYS
    #
    # The DQ layer normally handles this already, but this additional
    # protection prevents Iceberg MERGE from failing because of duplicate
    # source rows.
    # -----------------------------------------------------------------------

    source_count = df.count()

    dedup_df = (
        df
        .dropDuplicates(primary_key_cols)
    )

    dedup_count = dedup_df.count()

    if source_count != dedup_count:

        print(
            f"  [ICEBERG] WARNING: "
            f"{source_count - dedup_count} duplicate source rows "
            f"removed before MERGE for {table_name}."
        )

    df = dedup_df

    # -----------------------------------------------------------------------
    # FIRST RUN / TABLE DOES NOT EXIST
    # -----------------------------------------------------------------------

    if not iceberg_table_exists(
        table_name
    ):

        print(
            "[ICEBERG] Table does not exist."
        )

        print(
            f"  [ICEBERG] Creating "
            f"{full_table}"
        )

        create_iceberg_table(
            df,
            table_name
        )

        return

    # -----------------------------------------------------------------------
    # EXISTING TABLE
    # -----------------------------------------------------------------------

    target_df = spark.table(
        full_table
    )

    target_columns = [
        field.name
        for field in target_df.schema.fields
    ]

    source_columns = df.columns

    # -----------------------------------------------------------------------
    # COMMON COLUMNS
    # -----------------------------------------------------------------------

    common_columns = [
        c
        for c in source_columns
        if c in target_columns
    ]

    if not common_columns:

        raise ValueError(
            f"No common columns between source and "
            f"Iceberg table {full_table}"
        )

    # -----------------------------------------------------------------------
    # VERIFY PRIMARY KEYS EXIST IN TARGET
    # -----------------------------------------------------------------------

    missing_target_pk = [
        c
        for c in primary_key_cols
        if c not in target_columns
    ]

    if missing_target_pk:

        raise ValueError(
            f"Primary-key columns missing from existing "
            f"Iceberg table {full_table}: "
            f"{missing_target_pk}"
        )

    # -----------------------------------------------------------------------
    # SOURCE TEMP VIEW
    # -----------------------------------------------------------------------

    temp_view = (
        f"src_{table_name}"
    )

    df.createOrReplaceTempView(
        temp_view
    )

    # -----------------------------------------------------------------------
    # UPDATE COLUMNS
    # -----------------------------------------------------------------------

    update_columns = [
        c
        for c in common_columns
        if c not in primary_key_cols
    ]

    if update_columns:

        update_assignments = ", ".join(
            [
                f"target.`{c}` = source.`{c}`"
                for c in update_columns
            ]
        )

    else:

        # If there are no non-PK columns, update the PK itself.
        update_assignments = ", ".join(
            [
                f"target.`{c}` = source.`{c}`"
                for c in primary_key_cols
            ]
        )

    # -----------------------------------------------------------------------
    # INSERT
    # -----------------------------------------------------------------------

    insert_columns = ", ".join(
        [
            f"`{c}`"
            for c in common_columns
        ]
    )

    insert_values = ", ".join(
        [
            f"source.`{c}`"
            for c in common_columns
        ]
    )

    # -----------------------------------------------------------------------
    # MERGE CONDITION
    # -----------------------------------------------------------------------

    merge_condition = build_merge_condition(
        primary_key_cols
    )

    # -----------------------------------------------------------------------
    # MERGE SQL
    # -----------------------------------------------------------------------

    merge_sql = f"""
        MERGE INTO {full_table} AS target

        USING {temp_view} AS source

        ON {merge_condition}

        WHEN MATCHED THEN
            UPDATE SET
                {update_assignments}

        WHEN NOT MATCHED THEN
            INSERT (
                {insert_columns}
            )
            VALUES (
                {insert_values}
            )
    """

    print(
        f"  [ICEBERG] Executing MERGE "
        f"for {table_name}"
    )

    spark.sql(
        merge_sql
    )

    print(
        f"  [ICEBERG] MERGE completed "
        f"for {table_name}"
    )


# ═══════════════════════════════════════════════════════════════════════════════
# SECTION 5 — ENSURE ICEBERG DATABASE
# ═══════════════════════════════════════════════════════════════════════════════

ensure_iceberg_database()


# ═══════════════════════════════════════════════════════════════════════════════
# SECTION 6 — READ MARKETING QUALIFIED LEADS
#               GLUE JOB BOOKMARK ENABLED
# ═══════════════════════════════════════════════════════════════════════════════

print(
    "\n>>> [STAGE 1] Reading "
    "marketing_qualified_leads ..."
)

print(
    ">>> [BOOKMARK] Glue Job Bookmark enabled "
    "for marketing_qualified_leads"
)


mql_dyf = (
    glueContext.create_dynamic_frame.from_options(

        connection_type="s3",

        connection_options={
            "paths": [
                f"{BRONZE_BASE}marketing_qualified_leads/"
            ],
            "recurse": True
        },

        format="csv",

        format_options={
            "withHeader": True,
            "separator": ","
        },

        transformation_ctx="mql_source"
    )
)


mql_raw = mql_dyf.toDF()


# ═══════════════════════════════════════════════════════════════════════════════
# SECTION 7 — MQL STANDARDISATION
# ═══════════════════════════════════════════════════════════════════════════════

print(
    "\n>>> [STAGE 1A] Standardising "
    "marketing_qualified_leads ..."
)


if not is_empty(mql_raw):

    # -----------------------------------------------------------------------
    # TRIM STRING COLUMNS
    # -----------------------------------------------------------------------

    str_cols_mql = [
        f.name
        for f in mql_raw.schema.fields
        if str(f.dataType) == "StringType()"
    ]

    for col_name in str_cols_mql:

        mql_raw = (
            mql_raw
            .withColumn(
                col_name,
                F.trim(
                    F.col(col_name)
                )
            )
        )

    # -----------------------------------------------------------------------
    # TYPE CONVERSION
    # -----------------------------------------------------------------------

    if "first_contact_date" in mql_raw.columns:

        mql_raw = (
            mql_raw
            .withColumn(
                "first_contact_date",
                F.to_date(
                    F.col("first_contact_date"),
                    "yyyy-MM-dd"
                )
            )
        )

else:

    print(
        "  [MQL] No new records returned by "
        "Glue Job Bookmark."
    )


# ═══════════════════════════════════════════════════════════════════════════════
# SECTION 8 — MQL DATA QUALITY
# ═══════════════════════════════════════════════════════════════════════════════

mql_errors = []


if is_empty(mql_raw):

    print(
        "\n>>> [STAGE 2] No new MQL records."
    )

    mql_clean = mql_raw

else:

    print(
        "\n>>> [STAGE 2] Applying DQ rules "
        "to marketing_qualified_leads ..."
    )

    # -----------------------------------------------------------------------
    # RULE 1 — PK NOT NULL
    # -----------------------------------------------------------------------

    mql_clean, err = split_valid_invalid(

        mql_raw,

        F.col("mql_id").isNotNull()
        &
        (
            F.trim(
                F.col("mql_id").cast("string")
            ) != ""
        ),

        "mql_id is NULL or empty"
    )

    mql_errors.append(err)

    # -----------------------------------------------------------------------
    # RULE 2 — PK DUPLICATE WITHIN CURRENT BATCH
    # -----------------------------------------------------------------------

    dup_mql_ids = (
        mql_clean
        .groupBy("mql_id")
        .count()
        .filter(
            F.col("count") > 1
        )
        .select("mql_id")
    )

    dup_mql = (
        mql_clean
        .join(
            dup_mql_ids,
            on="mql_id",
            how="inner"
        )
        .withColumn(
            "error_reason",
            F.lit(
                "Duplicate mql_id"
            )
        )
    )

    mql_clean = (
        mql_clean
        .join(
            dup_mql_ids,
            on="mql_id",
            how="left_anti"
        )
    )

    mql_errors.append(dup_mql)

    # -----------------------------------------------------------------------
    # RULE 3 — REQUIRED FIELDS
    # -----------------------------------------------------------------------

    required_mql = [
        "first_contact_date",
        "landing_page_id",
        "origin"
    ]

    for req_col in required_mql:

        mql_clean, err = split_valid_invalid(

            mql_clean,

            F.col(req_col).isNotNull()
            &
            (
                F.trim(
                    F.col(req_col).cast("string")
                ) != ""
            ),

            f"{req_col} is NULL or empty "
            f"(required field)"
        )

        mql_errors.append(err)

    # -----------------------------------------------------------------------
    # RULE 4 — FUTURE DATE
    # -----------------------------------------------------------------------

    mql_clean, err = split_valid_invalid(

        mql_clean,

        F.col("first_contact_date")
        <=
        F.current_date(),

        "first_contact_date is a future date"
    )

    mql_errors.append(err)

    # -----------------------------------------------------------------------
    # RULE 5 — ALLOWED ORIGIN
    # -----------------------------------------------------------------------

    allowed_origins = [
        "organic_search",
        "paid_search",
        "social",
        "email",
        "referral",
        "direct_traffic",
        "other"
    ]

    mql_clean, err = split_valid_invalid(

        mql_clean,

        F.col("origin").isin(
            allowed_origins
        )
        |
        F.col("origin").isNull(),

        "origin value not in allowed list"
    )

    mql_errors.append(err)


# ═══════════════════════════════════════════════════════════════════════════════
# SECTION 9 — WRITE MQL TO ICEBERG
# ═══════════════════════════════════════════════════════════════════════════════

print(
    "\n>>> [STAGE 3] Writing "
    "marketing_qualified_leads to Iceberg ..."
)


write_iceberg_merge(
    mql_clean,
    "marketing_qualified_leads",
    ["mql_id"]
)


# ═══════════════════════════════════════════════════════════════════════════════
# SECTION 10 — WRITE MQL ERRORS
# ═══════════════════════════════════════════════════════════════════════════════

mql_error_df = union_all(
    mql_errors
)


if (
    mql_error_df is not None
    and not is_empty(mql_error_df)
):

    (
        mql_error_df
        .write
        .mode("append")
        .parquet(
            f"{ERROR_BASE}"
            f"marketing_qualified_leads_errors/"
        )
    )

    print(
        "  MQL errors appended."
    )

else:

    print(
        "  MQL: No errors to write."
    )


# -----------------------------------------------------------------------
# MQL counts
# -----------------------------------------------------------------------

mql_clean_count = (
    mql_clean.count()
)

mql_error_count = (
    mql_error_df.count()
    if mql_error_df is not None
    else 0
)

print(
    f"\n  MQL clean rows: "
    f"{mql_clean_count}"
)

print(
    f"  MQL error rows: "
    f"{mql_error_count}"
)


# ═══════════════════════════════════════════════════════════════════════════════
# SECTION 11 — READ CLOSED DEALS
#                GLUE JOB BOOKMARK ENABLED
# ═══════════════════════════════════════════════════════════════════════════════

print(
    "\n>>> [STAGE 4] Reading closed_deals ..."
)

print(
    ">>> [BOOKMARK] Glue Job Bookmark enabled "
    "for closed_deals"
)


cd_dyf = (
    glueContext.create_dynamic_frame.from_options(

        connection_type="s3",

        connection_options={
            "paths": [
                f"{BRONZE_BASE}closed_deals/"
            ],
            "recurse": True
        },

        format="csv",

        format_options={
            "withHeader": True,
            "separator": ","
        },

        transformation_ctx="closed_deals_source"
    )
)


cd_raw = cd_dyf.toDF()


# ═══════════════════════════════════════════════════════════════════════════════
# SECTION 12 — CLOSED DEALS STANDARDISATION
# ═══════════════════════════════════════════════════════════════════════════════

print(
    "\n>>> [STAGE 4A] Standardising "
    "closed_deals ..."
)


if not is_empty(cd_raw):

    # -----------------------------------------------------------------------
    # TRIM STRING COLUMNS
    # -----------------------------------------------------------------------

    str_cols_cd = [
        f.name
        for f in cd_raw.schema.fields
        if str(f.dataType) == "StringType()"
    ]

    for col_name in str_cols_cd:

        cd_raw = (
            cd_raw
            .withColumn(
                col_name,
                F.trim(
                    F.col(col_name)
                )
            )
        )

    # -----------------------------------------------------------------------
    # TYPE CASTING
    # -----------------------------------------------------------------------

    if "won_date" in cd_raw.columns:

        cd_raw = (
            cd_raw
            .withColumn(
                "won_date",
                F.to_timestamp(
                    F.when(
                        F.trim(
                            F.col("won_date")
                        ) == "",
                        None
                    ).otherwise(
                        F.col("won_date")
                    ),
                    "yyyy-MM-dd HH:mm:ss"
                )
            )
        )

    if "declared_product_catalog_size" in cd_raw.columns:

        cd_raw = (
            cd_raw
            .withColumn(
                "declared_product_catalog_size",
                F.expr(
                    "try_cast("
                    "NULLIF("
                    "TRIM(declared_product_catalog_size), "
                    "''"
                    ") AS DOUBLE)"
                )
            )
        )

    if "declared_monthly_revenue" in cd_raw.columns:

        cd_raw = (
            cd_raw
            .withColumn(
                "declared_monthly_revenue",
                F.expr(
                    "try_cast("
                    "NULLIF("
                    "TRIM(declared_monthly_revenue), "
                    "''"
                    ") AS DOUBLE)"
                )
            )
        )

else:

    print(
        "  [CD] No new records returned by "
        "Glue Job Bookmark."
    )


# ═══════════════════════════════════════════════════════════════════════════════
# SECTION 13 — CLOSED DEALS DQ
# ═══════════════════════════════════════════════════════════════════════════════

cd_errors = []


if is_empty(cd_raw):

    print(
        "\n>>> [STAGE 5] No new closed-deal records."
    )

    cd_clean = cd_raw

else:

    print(
        "\n>>> [STAGE 5] Applying DQ rules "
        "to closed_deals ..."
    )

    # -----------------------------------------------------------------------
    # RULE 1 — PK NOT NULL
    # -----------------------------------------------------------------------

    cd_clean, err = split_valid_invalid(

        cd_raw,

        F.col("seller_id").isNotNull()
        &
        (
            F.trim(
                F.col("seller_id").cast("string")
            ) != ""
        ),

        "seller_id is NULL or empty"
    )

    cd_errors.append(err)

    # -----------------------------------------------------------------------
    # RULE 2 — PK DUPLICATE WITHIN CURRENT BATCH
    # -----------------------------------------------------------------------

    dup_cd_ids = (
        cd_clean
        .groupBy("seller_id")
        .count()
        .filter(
            F.col("count") > 1
        )
        .select("seller_id")
    )

    dup_cd = (
        cd_clean
        .join(
            dup_cd_ids,
            on="seller_id",
            how="inner"
        )
        .withColumn(
            "error_reason",
            F.lit(
                "Duplicate seller_id"
            )
        )
    )

    cd_clean = (
        cd_clean
        .join(
            dup_cd_ids,
            on="seller_id",
            how="left_anti"
        )
    )

    cd_errors.append(dup_cd)

    # -----------------------------------------------------------------------
    # RULE 3 — REQUIRED FIELDS
    # -----------------------------------------------------------------------

    required_cd = [
        "mql_id",
        "sdr_id",
        "sr_id",
        "won_date",
        "business_segment",
        "lead_type",
        "business_type"
    ]

    for req_col in required_cd:

        cd_clean, err = split_valid_invalid(

            cd_clean,

            F.col(req_col).isNotNull()
            &
            (
                F.trim(
                    F.col(req_col).cast("string")
                ) != ""
            ),

            f"{req_col} is NULL or empty "
            f"(required field)"
        )

        cd_errors.append(err)

    # -----------------------------------------------------------------------
    # RULE 4 — FUTURE WON DATE
    # -----------------------------------------------------------------------

    cd_clean, err = split_valid_invalid(

        cd_clean,

        F.col("won_date")
        <=
        F.current_timestamp(),

        "won_date is a future date"
    )

    cd_errors.append(err)

    # -----------------------------------------------------------------------
    # RULE 5 — REVENUE >= 0
    # -----------------------------------------------------------------------

    cd_clean, err = split_valid_invalid(

        cd_clean,

        F.col(
            "declared_monthly_revenue"
        ).isNull()
        |
        (
            F.col(
                "declared_monthly_revenue"
            ) >= 0
        ),

        "declared_monthly_revenue is negative "
        "(out of range)"
    )

    cd_errors.append(err)

    # -----------------------------------------------------------------------
    # RULE 6 — PRODUCT CATALOG SIZE >= 0
    # -----------------------------------------------------------------------

    cd_clean, err = split_valid_invalid(

        cd_clean,

        F.col(
            "declared_product_catalog_size"
        ).isNull()
        |
        (
            F.col(
                "declared_product_catalog_size"
            ) >= 0
        ),

        "declared_product_catalog_size is negative "
        "(out of range)"
    )

    cd_errors.append(err)

    # -----------------------------------------------------------------------
    # RULE 7 — ALLOWED BUSINESS TYPE
    # -----------------------------------------------------------------------

    allowed_biz_types = [
        "reseller",
        "manufacturer",
        "both",
        "other"
    ]

    cd_clean, err = split_valid_invalid(

        cd_clean,

        F.col("business_type").isin(
            allowed_biz_types
        )
        |
        F.col("business_type").isNull(),

        "business_type value not in allowed list"
    )

    cd_errors.append(err)


# ═══════════════════════════════════════════════════════════════════════════════
# SECTION 14 — REFERENTIAL INTEGRITY
# ═══════════════════════════════════════════════════════════════════════════════

print(
    "\n>>> [RI] Validating closed_deals.mql_id "
    "against marketing_qualified_leads ..."
)


if is_empty(cd_clean):

    print(
        "  [RI] No clean closed-deal records "
        "requiring RI validation."
    )

else:

    if not iceberg_table_exists(
        "marketing_qualified_leads"
    ):

        print(
            "  [RI] MQL Iceberg table does not exist."
        )

        ri_error = (
            cd_clean
            .withColumn(
                "error_reason",
                F.lit(
                    "marketing_qualified_leads table "
                    "does not exist "
                    "(RI validation unavailable)"
                )
            )
        )

        cd_clean = cd_clean.limit(0)

        cd_errors.append(
            ri_error
        )

    else:

        mql_iceberg_table = (
            iceberg_table_name(
                "marketing_qualified_leads"
            )
        )

        valid_mql_ids = (
            spark.table(
                mql_iceberg_table
            )
            .select(
                "mql_id"
            )
            .distinct()
        )

        # -------------------------------------------------------------------
        # RI ERRORS
        # -------------------------------------------------------------------

        ri_error = (
            cd_clean
            .join(
                valid_mql_ids,
                on="mql_id",
                how="left_anti"
            )
            .withColumn(
                "error_reason",
                F.lit(
                    "mql_id not found in "
                    "marketing_qualified_leads "
                    "(RI violation)"
                )
            )
        )

        # -------------------------------------------------------------------
        # KEEP RI VALID RECORDS
        # -------------------------------------------------------------------

        cd_clean = (
            cd_clean
            .join(
                valid_mql_ids,
                on="mql_id",
                how="inner"
            )
        )

        cd_errors.append(
            ri_error
        )


# ═══════════════════════════════════════════════════════════════════════════════
# SECTION 15 — WRITE CLOSED DEALS TO ICEBERG
# ═══════════════════════════════════════════════════════════════════════════════

print(
    "\n>>> [STAGE 6] Writing "
    "closed_deals to Iceberg ..."
)


write_iceberg_merge(
    cd_clean,
    "closed_deals",
    ["seller_id"]
)


# ═══════════════════════════════════════════════════════════════════════════════
# SECTION 16 — WRITE CLOSED DEALS ERRORS
# ═══════════════════════════════════════════════════════════════════════════════

cd_error_df = union_all(
    cd_errors
)


if (
    cd_error_df is not None
    and not is_empty(cd_error_df)
):

    (
        cd_error_df
        .write
        .mode("append")
        .parquet(
            f"{ERROR_BASE}"
            f"closed_deals_errors/"
        )
    )

    print(
        "  Closed-deals errors appended."
    )

else:

    print(
        "  Closed-deals: No errors to write."
    )


# -----------------------------------------------------------------------
# Closed-deals counts
# -----------------------------------------------------------------------

cd_clean_count = (
    cd_clean.count()
)

cd_error_count = (
    cd_error_df.count()
    if cd_error_df is not None
    else 0
)

print(
    f"\n  CD clean rows: "
    f"{cd_clean_count}"
)

print(
    f"  CD error rows: "
    f"{cd_error_count}"
)


# ═══════════════════════════════════════════════════════════════════════════════
# SECTION 17 — COMPLETE
# ═══════════════════════════════════════════════════════════════════════════════

print(
    "\n>>> ====================================="
)

print(
    ">>> Marketing Funnel Silver Complete"
)

print(
    ">>> Storage: Apache Iceberg"
)

print(
    ">>> Source: CSV files in S3"
)

print(
    ">>> Write mode: MERGE / UPSERT"
)

print(
    ">>> Incremental processing: "
    "Glue Job Bookmarks"
)

print(
    ">>> Error tables: Parquet APPEND"
)

print(
    ">>> Empty bookmarked batches: SAFE"
)

print(
    ">>> ====================================="
)


# ═══════════════════════════════════════════════════════════════════════════════
# SECTION 18 — COMMIT
# ═══════════════════════════════════════════════════════════════════════════════

job.commit()


print(
    "\n>>> Job completed successfully."
)
