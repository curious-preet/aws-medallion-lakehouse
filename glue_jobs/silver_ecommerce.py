import sys
from datetime import datetime, timezone

import boto3
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType
from pyspark.sql.window import Window

# ═══════════════════════════════════════════════════════════════════
# SECTION 1 — INIT
# ═══════════════════════════════════════════════════════════════════

args = getResolvedOptions(
    sys.argv,
    ["JOB_NAME"]
)

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)


# ═══════════════════════════════════════════════════════════════════
# SECTION 2 — DATABASE / CATALOG CONFIG
# ═══════════════════════════════════════════════════════════════════

ICEBERG_CATALOG = "glue_catalog"
ICEBERG_DATABASE = "silver"


def iceberg_table_name(table_name: str) -> str:
    return (
        f"{ICEBERG_CATALOG}."
        f"{ICEBERG_DATABASE}."
        f"{table_name}"
    )


# ═══════════════════════════════════════════════════════════════════
# SECTION 3 — GLOBAL CONFIG
# ═══════════════════════════════════════════════════════════════════

BRONZE_BASE = (
    "s3://dms-ecommerce-bronze/ecommerce/"
)

ERROR_BASE = (
    "s3://ecommerce-silver-bucket/"
    "iceberg/ecommerce_errors/"
)

CHECKPOINT_TABLE = (
    "s3://ecommerce-silver-bucket/"
    "checkpoints/iceberg/"
    "ecommerce"
)

TODAY = datetime.now(timezone.utc).strftime("%Y-%m-%d")

RUN_TIMESTAMP = datetime.now(timezone.utc).strftime(
    "%Y-%m-%d %H:%M:%S"
)


# ═══════════════════════════════════════════════════════════════════
# SECTION 4 — TABLE CONFIGS
# ═══════════════════════════════════════════════════════════════════

TABLE_CONFIGS = {

    "customers": {

        "primary_key": [
            "customer_id"
        ],

        "required_cols": [
            "customer_id",
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state"
        ],

        "date_cols": [],

        "fk_refs": {},

        "format_checks": {
            "customer_state": r"^[A-Z]{2}$"
        },

        "range_checks": {
            "customer_zip_code_prefix": (
                1000,
                99999
            )
        }
    },

    "geolocations": {

        "primary_key": [
            "geolocation_zip_code_prefix"
        ],

        "required_cols": [
            "geolocation_zip_code_prefix",
            "geolocation_lat",
            "geolocation_lng",
            "geolocation_city",
            "geolocation_state"
        ],

        "date_cols": [],

        "fk_refs": {},

        "format_checks": {
            "geolocation_state": r"^[A-Z]{2}$"
        },

        "range_checks": {
            "geolocation_lat": (
                -90.0,
                90.0
            ),

            "geolocation_lng": (
                -180.0,
                180.0
            )
        }
    },

    "order_items": {

        "primary_key": [
            "order_id",
            "order_item_id"
        ],

        "required_cols": [
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "price",
            "freight_value"
        ],

        "date_cols": [
            "shipping_limit_date"
        ],

        "fk_refs": {

            "order_id": (
                "orders",
                "order_id"
            ),

            "product_id": (
                "products",
                "product_id"
            ),

            "seller_id": (
                "sellers",
                "seller_id"
            )
        },

        "format_checks": {},

        "range_checks": {

            "price": (
                0.0,
                100000.0
            ),

            "freight_value": (
                0.0,
                10000.0
            )
        }
    },

    "order_payments": {

        "primary_key": [
            "order_id",
            "payment_sequential"
        ],

        "required_cols": [
            "order_id",
            "payment_sequential",
            "payment_type",
            "payment_value"
        ],

        "date_cols": [],

        "fk_refs": {
            "order_id": (
                "orders",
                "order_id"
            )
        },

        "format_checks": {

            "payment_type":
                r"^(credit_card|debit_card|voucher|boleto|not_defined)$"
        },

        "range_checks": {

            "payment_installments": (
                0,
                24
            ),

            "payment_value": (
                0.0,
                500000.0
            )
        }
    },

    "orders": {

        "primary_key": [
            "order_id"
        ],

        "required_cols": [
            "order_id",
            "customer_id",
            "order_status",
            "order_purchase_timestamp"
        ],

        "date_cols": [
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date"
        ],

        "fk_refs": {
            "customer_id": (
                "customers",
                "customer_id"
            )
        },

        "format_checks": {

            "order_status":
                r"^(delivered|shipped|canceled|unavailable|invoiced|processing|created|approved)$"
        },

        "range_checks": {}
    },

    "product_category_name_translation": {

        "primary_key": [
            "product_category_name"
        ],

        "required_cols": [
            "product_category_name",
            "product_category_name_english"
        ],

        "date_cols": [],

        "fk_refs": {},

        "format_checks": {},

        "range_checks": {}
    },

    "products": {

        "primary_key": [
            "product_id"
        ],

        "required_cols": [
            "product_id",
            "product_category_name"
        ],

        "date_cols": [],

        "fk_refs": {

            "product_category_name": (
                "product_category_name_translation",
                "product_category_name"
            )
        },

        "format_checks": {},

        "range_checks": {

            "product_weight_g": (
                0,
                100000
            ),

            "product_length_cm": (
                0,
                500
            ),

            "product_height_cm": (
                0,
                500
            ),

            "product_width_cm": (
                0,
                500
            )
        }
    },

    "sellers": {

        "primary_key": [
            "seller_id"
        ],

        "required_cols": [
            "seller_id",
            "seller_zip_code_prefix",
            "seller_city",
            "seller_state"
        ],

        "date_cols": [],

        "fk_refs": {},

        "format_checks": {

            "seller_state": r"^[A-Z]{2}$"
        },

        "range_checks": {

            "seller_zip_code_prefix": (
                1000,
                99999
            )
        }
    }
}


LOAD_ORDER = [
    "customers",
    "geolocations",
    "product_category_name_translation",
    "products",
    "sellers",
    "orders",
    "order_items",
    "order_payments"
]


# ═══════════════════════════════════════════════════════════════════
# SECTION 5 — TRIM CONFIG
# ═══════════════════════════════════════════════════════════════════

TRIM_CONFIGS = {

    "customers": [
        "customer_id",
        "customer_city",
        "customer_state"
    ],

    "geolocations": [
        "geolocation_city",
        "geolocation_state"
    ],

    "order_items": [
        "order_id",
        "product_id",
        "seller_id"
    ],

    "order_payments": [
        "order_id",
        "payment_type"
    ],

    "orders": [
        "order_id",
        "customer_id",
        "order_status"
    ],

    "product_category_name_translation": [
        "product_category_name",
        "product_category_name_english"
    ],

    "products": [
        "product_id",
        "product_category_name"
    ],

    "sellers": [
        "seller_id",
        "seller_city",
        "seller_state"
    ]
}


# ═══════════════════════════════════════════════════════════════════
# SECTION 6 — CHECKPOINT HELPERS
# ═══════════════════════════════════════════════════════════════════

def load_checkpoint() -> dict:

    try:

        df = spark.read.parquet(
            CHECKPOINT_TABLE
        )

        return {
            row["table_name"]:
                row["last_processed_ts"]
            for row in df.collect()
        }

    except Exception as e:  # noqa: BLE001
        print(f"No checkpoint found: {e}")
        return {}


def save_checkpoint(
    checkpoints: dict
):

    if not checkpoints:
        print(
            "  ℹ️ No checkpoints to save."
        )
        return

    rows = [
        (
            k,
            v
        )
        for k, v in checkpoints.items()
    ]

    schema = StructType([

        StructField(
            "table_name",
            StringType(),
            False
        ),

        StructField(
            "last_processed_ts",
            StringType(),
            False
        )
    ])

    (
        spark.createDataFrame(
            rows,
            schema
        )
        .write
        .mode("overwrite")
        .parquet(
            CHECKPOINT_TABLE
        )
    )

    print(
        f"  💾 Checkpoints saved: "
        f"{list(checkpoints.keys())}"
    )


def get_new_files(
    table_name: str,
    last_ts: str
) -> list:

    s3 = boto3.client("s3")

    bucket = "dms-ecommerce-bronze"

    prefix = (
        f"ecommerce/{table_name}/"
    )

    if last_ts:
        cutoff = datetime.strptime(
            last_ts,
            "%Y-%m-%d %H:%M:%S"
        ).replace(tzinfo=timezone.utc)

    else:
        cutoff = datetime.min.replace(tzinfo=timezone.utc)

    new_files = []

    paginator = s3.get_paginator(
        "list_objects_v2"
    )

    for page in paginator.paginate(
        Bucket=bucket,
        Prefix=prefix
    ):

        for obj in page.get(
            "Contents",
            []
        ):

            if not obj["Key"].endswith(
                ".parquet"
            ):
                continue

            modified = obj["LastModified"]

            if modified > cutoff:
                new_files.append(f"s3://{bucket}/{obj['Key']}")

    return sorted(new_files)


# ═══════════════════════════════════════════════════════════════════
# SECTION 7 — TABLE TRANSFORMATIONS
# ═══════════════════════════════════════════════════════════════════


def trim_string_columns(
    df: DataFrame,
    table_name: str
) -> DataFrame:

    cols_to_trim = TRIM_CONFIGS.get(
        table_name,
        []
    )

    multi_space_cols = {
        "customer_city",
        "customer_state",
        "seller_city",
        "seller_state",
        "geolocation_city",
        "geolocation_state",
        "product_category_name",
        "product_category_name_english"
    }

    for col_name in cols_to_trim:

        if col_name not in df.columns:
            continue

        if col_name in multi_space_cols:

            df = df.withColumn(
                col_name,
                F.regexp_replace(
                    F.trim(
                        F.col(col_name)
                    ),
                    r"\s{2,}",
                    " "
                )
            )

        else:

            df = df.withColumn(
                col_name,
                F.trim(
                    F.col(col_name)
                )
            )

    return df


def cast_date_columns_safe(
    df: DataFrame,
    date_cols: list
) -> DataFrame:
    """
    Safely cast configured date columns to TIMESTAMP.

    Blank strings and malformed timestamp values become NULL instead
    of causing Spark ANSI CAST_INVALID_INPUT failures.
    """
    for col_name in date_cols:

        if col_name in df.columns:

            df = df.withColumn(
                col_name,
                F.expr(
                    f"try_cast(`{col_name}` AS TIMESTAMP)"
                )
            )

    return df


def add_order_items_derived_cols(
    df: DataFrame
) -> DataFrame:

    return df.withColumn(

        "total_item_value",

        F.round(

            F.col("price")
            .cast(DoubleType())

            +

            F.col("freight_value")
            .cast(DoubleType()),

            2
        )
    )


def apply_table_transformations(
    df: DataFrame,
    table_name: str
) -> DataFrame:

    df = trim_string_columns(
        df,
        table_name
    )

    date_cols = TABLE_CONFIGS[table_name].get(
        "date_cols",
        []
    )

    if date_cols:

        df = cast_date_columns_safe(
            df,
            date_cols
        )

    if table_name == "order_items":

        df = add_order_items_derived_cols(
            df
        )

    return df


# ═══════════════════════════════════════════════════════════════════
# SECTION 8 — CORE VALIDATION
# ═══════════════════════════════════════════════════════════════════

def assert_split_reconciled(
    input_df: DataFrame,
    clean_df: DataFrame,
    error_df: DataFrame,
    stage_name: str
):
    input_count = input_df.count()
    clean_count = clean_df.count()
    error_count = error_df.count()
    diff = input_count - (clean_count + error_count)

    if diff != 0:
        print (
            f"input={input_count}, clean={clean_count}, error={error_count}, diff={diff}"
        )


def validate_and_split(
    df: DataFrame,
    config: dict,
    table_name: str
):

    pk_cols = config["primary_key"]

    required_cols = config[
        "required_cols"
    ]

    date_cols = config[
        "date_cols"
    ]

    format_checks = config[
        "format_checks"
    ]

    range_checks = config[
        "range_checks"
    ]

    # ---------------------------------------------------------------
    # IMPORTANT:
    # Fail immediately if PK columns are absent.
    # ---------------------------------------------------------------

    missing_pk_cols = [
        pk
        for pk in pk_cols
        if pk not in df.columns
    ]

    if missing_pk_cols:

        raise ValueError(
            f"[{table_name}] Missing "
            f"primary-key columns: "
            f"{missing_pk_cols}"
        )

    df = (
        df

        .withColumn(
            "_run_ts",
            F.lit(RUN_TIMESTAMP)
        )

        .withColumn(
            "_source_file",
            F.input_file_name()
        )
    )

    error_condition = F.lit(False)

    error_reasons = F.lit("")

    helper_cols_to_drop = []

    # ---------------------------------------------------------------
    # R1 — PK NULL
    # ---------------------------------------------------------------

    pk_null_cond = F.lit(False)

    for pk in pk_cols:

        pk_null_cond = (
            pk_null_cond
            |
            F.col(pk).isNull()
        )

    error_condition |= pk_null_cond

    error_reasons = F.when(
        pk_null_cond,

        F.concat(
            error_reasons,

            F.lit(
                f"|R1:PK_NULL:{pk_cols}"
            )
        )

    ).otherwise(
        error_reasons
    )

    # ---------------------------------------------------------------
    # R2 — PK DUPLICATE
    # ---------------------------------------------------------------

    # w = Window.partitionBy(
    #     *pk_cols
    # )

    # df = df.withColumn(
    #     "_pk_count",
    #     F.count("*").over(w)
    # )

    # dup_cond = (
    #     F.col("_pk_count") > 1
    # )

    # error_condition |= dup_cond

    # error_reasons = F.when(
    #     dup_cond,

    #     F.concat(
    #         error_reasons,

    #         F.lit(
    #             f"|R2:PK_DUPLICATE:{pk_cols}"
    #         )
    #     )

    # ).otherwise(
    #     error_reasons
    # )

    # helper_cols_to_drop.append(
    #     "_pk_count"
    # )

    # ---------------------------------------------------------------
    # R3 — REQUIRED NULL
    # ---------------------------------------------------------------

    for col_name in required_cols:

        if col_name not in df.columns:
            continue

        c = (

            F.col(col_name).isNull()

            |

            (
                F.trim(
                    F.col(col_name)
                    .cast("string")
                )
                == ""
            )
        )

        error_condition |= c

        error_reasons = F.when(

            c,

            F.concat(

                error_reasons,

                F.lit(
                    f"|R3:REQUIRED_NULL:"
                    f"{col_name}"
                )
            )

        ).otherwise(
            error_reasons
        )

    # ---------------------------------------------------------------
    # R4 — FUTURE DATE
    # ---------------------------------------------------------------

    for col_name in date_cols:

        if col_name not in df.columns:
            continue

        ts_col = (
            f"_{col_name}_ts"
        )

        df = df.withColumn(
            ts_col,
            F.expr(
                f"try_cast(`{col_name}` AS TIMESTAMP)"
            )
        )

        c = (
            (F.col(ts_col) > F.current_timestamp())
            & F.col(ts_col).isNotNull()
        )

        error_condition |= c

        error_reasons = F.when(

            c,

            F.concat(

                error_reasons,

                F.lit(
                    f"|R4:FUTURE_DATE:"
                    f"{col_name}"
                )
            )

        ).otherwise(
            error_reasons
        )

        helper_cols_to_drop.append(
            ts_col
        )

    # ---------------------------------------------------------------
    # R5 — FORMAT
    # ---------------------------------------------------------------

    for col_name, pattern in (
        format_checks.items()
    ):

        if col_name not in df.columns:
            continue

        c = (

            ~F.col(col_name).rlike(
                pattern
            )

            &

            F.col(col_name).isNotNull()
        )

        error_condition |= c

        error_reasons = F.when(

            c,

            F.concat(

                error_reasons,

                F.lit(
                    f"|R5:INVALID_FORMAT:"
                    f"{col_name}"
                )
            )

        ).otherwise(
            error_reasons
        )

    # ---------------------------------------------------------------
    # R6 — RANGE
    # ---------------------------------------------------------------

    for col_name, (
        mn,
        mx
    ) in range_checks.items():

        if col_name not in df.columns:
            continue

        numeric_col = (
            F.col(col_name)
            .cast("double")
        )

        c = (

            (
                numeric_col < mn
            )

            |

            (
                numeric_col > mx
            )

        ) & F.col(
            col_name
        ).isNotNull()

        error_condition |= c

        error_reasons = F.when(

            c,

            F.concat(

                error_reasons,

                F.lit(
                    f"|R6:OUT_OF_RANGE:"
                    f"{col_name}"
                    f"[{mn},{mx}]"
                )
            )

        ).otherwise(
            error_reasons
        )

    # ---------------------------------------------------------------
    # Apply validation
    # ---------------------------------------------------------------

    df = (

        df

        .withColumn(
            "_error_flag",
            F.coalesce(error_condition, F.lit(False))
        )

        .withColumn(
            "_error_reason",
            error_reasons
        )
    )

    drop_list = [
        c
        for c in helper_cols_to_drop
        if c in df.columns
    ]

    if drop_list:

        df = df.drop(
            *drop_list
        )

    clean_df = (

        df

        .filter(
            ~F.col("_error_flag")
        )

        .drop(
            "_error_flag",
            "_error_reason"
        )
    )

    error_df = (

        df

        .filter(
            F.col("_error_flag")
        )

        .withColumn(
            "_table_name",
            F.lit(table_name)
        )

        .withColumn(
            "_error_date",
            F.lit(TODAY)
        )
    )

    assert_split_reconciled(
        df,
        clean_df,
        error_df,
        f"{table_name}.validate_and_split"
    )

    return clean_df, error_df


# ═══════════════════════════════════════════════════════════════════
# SECTION 9 — FOREIGN KEY VALIDATION
# ═══════════════════════════════════════════════════════════════════

def validate_foreign_keys(
    df: DataFrame,
    config: dict,
    table_name: str,
    silver_dfs: dict
):

    fk_refs = config.get(
        "fk_refs",
        {}
    )

    error_condition = F.lit(False)

    error_reasons = F.lit("")

    helper_cols_to_drop = []

    for fk_col, (
        ref_table,
        ref_col
    ) in fk_refs.items():

        if fk_col not in df.columns:
            continue

        if ref_table not in silver_dfs:

            try:

                silver_dfs[ref_table] = (
                    spark.table(
                        iceberg_table_name(
                            ref_table
                        )
                    )
                )

            except Exception:  # noqa: BLE001

                print(
                    f"  ⚠️ [{ref_table}] "
                    f"not found — skipping FK "
                    f"[{fk_col}]"
                )

                continue

        ref_keys = (

            silver_dfs[ref_table]

            .select(
                ref_col
            )

            .distinct()

            .withColumnRenamed(
                ref_col,
                f"_ref_{fk_col}"
            )
        )

        df = (

            df

            .join(

                ref_keys,

                df[fk_col]
                ==
                F.col(
                    f"_ref_{fk_col}"
                ),

                "left"
            )

            .withColumn(

                f"_fk_miss_{fk_col}",

                (

                    F.col(
                        f"_ref_{fk_col}"
                    ).isNull()

                    &

                    F.col(
                        fk_col
                    ).isNotNull()
                )
            )
        )

        c = F.col(
            f"_fk_miss_{fk_col}"
        )

        error_condition |= c

        error_reasons = F.when(

            c,

            F.concat(

                error_reasons,

                F.lit(
                    f"|FK_MISSING:"
                    f"{fk_col}"
                    f"->{ref_table}.{ref_col}"
                )
            )

        ).otherwise(
            error_reasons
        )

        helper_cols_to_drop.extend([

            f"_ref_{fk_col}",

            f"_fk_miss_{fk_col}"
        ])

    df = (

        df

        .withColumn(
            "_fk_error_flag",
            F.coalesce(error_condition, F.lit(False))
        )

        .withColumn(
            "_fk_error_reason",
            error_reasons
        )
    )

    drop_list = [

        c

        for c in helper_cols_to_drop

        if c in df.columns
    ]

    if drop_list:

        df = df.drop(
            *drop_list
        )

    clean_df = (

        df

        .filter(
            ~F.col("_fk_error_flag")
        )

        .drop(
            "_fk_error_flag",
            "_fk_error_reason"
        )
    )

    error_df = (

        df

        .filter(
            F.col("_fk_error_flag")
        )

        .withColumn(
            "_table_name",
            F.lit(table_name)
        )

        .withColumn(
            "_error_reason",
            F.col("_fk_error_reason")
        )

        .withColumn(
            "_error_flag",
            F.lit(True)
        )

        .withColumn(
            "_error_date",
            F.lit(TODAY)
        )

        .drop(
            "_fk_error_flag",
            "_fk_error_reason"
        )
    )

    assert_split_reconciled(
        df,
        clean_df,
        error_df,
        f"{table_name}.validate_foreign_keys"
    )

    return (
        clean_df,
        error_df,
        silver_dfs
    )


# ═══════════════════════════════════════════════════════════════════
# SECTION 10 — ICEBERG HELPERS
# ═══════════════════════════════════════════════════════════════════

def ensure_iceberg_database():

    spark.sql(
        f"""
        CREATE DATABASE IF NOT EXISTS
        {ICEBERG_CATALOG}.{ICEBERG_DATABASE}
        """
    )


def iceberg_table_exists(
    table_name: str
) -> bool:

    try:

        spark.table(
            iceberg_table_name(
                table_name
            )
        )

        return True

    except Exception:  # noqa: BLE001
        return False


def create_iceberg_table_from_df(
    df: DataFrame,
    table_name: str,
    primary_key: list
):

    full_table = iceberg_table_name(
        table_name
    )

    print(
        f"  🧊 Creating Iceberg table: "
        f"{full_table}"
    )

    table_df = df

    if "_cdc_op" in table_df.columns:

        table_df = table_df.drop(
            "_cdc_op"
        )

    (
        table_df.writeTo(
            full_table
        )

        .using("iceberg")

        .tableProperty(
            "format-version",
            "2"
        )

        .create()
    )

    print(
        f"  🧊 Iceberg table created: "
        f"{full_table}"
    )


# ═══════════════════════════════════════════════════════════════════
# IMPORTANT MERGE HELPER
#
# The source PK is renamed:
#
#     order_id
#
# to:
#
#     _merge_order_id
#
# This prevents Spark/Iceberg from resolving:
#
#     target.order_id = order_id
#
# ambiguously.
# ═══════════════════════════════════════════════════════════════════

def build_merge_condition(
    target_alias: str,
    source_alias: str,
    primary_key: list
) -> str:

    conditions = []

    for pk in primary_key:

        conditions.append(

            f"{target_alias}.`{pk}` = "
            f"{source_alias}.`_merge_{pk}`"
        )

    return " AND ".join(
        conditions
    )


def write_silver_iceberg(
    df: DataFrame,
    table_name: str,
    primary_key: list
):

    print(
        f"\n  🧊 Iceberg MERGE: "
        f"{table_name}"
    )

    # ---------------------------------------------------------------
    # Validate PK presence
    # ---------------------------------------------------------------

    missing_pk = [

        pk

        for pk in primary_key

        if pk not in df.columns
    ]

    if missing_pk:

        raise ValueError(

            f"[{table_name}] Missing "
            f"primary-key columns: "
            f"{missing_pk}"
        )

    # ---------------------------------------------------------------
    # Empty DataFrame
    # ---------------------------------------------------------------

    if df.limit(1).count() == 0:

        print(
            f"  ⏭️ [{table_name}] "
            f"No records to merge."
        )

        return

    ensure_iceberg_database()

    full_table = iceberg_table_name(
        table_name
    )

    # ---------------------------------------------------------------
    # Add ingestion date
    # ---------------------------------------------------------------

    if "_ingestion_date" not in df.columns:

        df = df.withColumn(
            "_ingestion_date",
            F.lit(TODAY)
        )

    # ---------------------------------------------------------------
    # Normalize CDC operation
    # ---------------------------------------------------------------

    if "_cdc_op" not in df.columns:

        df = df.withColumn(
            "_cdc_op",
            F.lit("U")
        )

    df = df.withColumn(

        "_cdc_op",

        F.upper(
            F.trim(
                F.col("_cdc_op")
                .cast("string")
            )
        )
    )

    # ---------------------------------------------------------------
    # FIRST RUN
    # ---------------------------------------------------------------

    if not iceberg_table_exists(
        table_name
    ):

        initial_df = (

            df

            .filter(
                F.col("_cdc_op") != "D"
            )

            .drop(
                "_cdc_op"
            )
        )

        if initial_df.limit(1).count() > 0:

            create_iceberg_table_from_df(

                initial_df,

                table_name,

                primary_key
            )

        else:

            print(
                f"  ⏭️ [{table_name}] "
                f"Only DELETE records on "
                f"first run. Nothing created."
            )

        return

    # ---------------------------------------------------------------
    # Get target schema
    # ---------------------------------------------------------------

    target_df = spark.table(
        full_table
    )

    target_schema = target_df.schema

    target_columns = [
        field.name
        for field in target_schema
    ]

    # ---------------------------------------------------------------
    # Check source columns against target
    # ---------------------------------------------------------------

    source_columns = df.columns

    missing_target_columns = [

        col_name

        for col_name in target_columns

        if col_name not in source_columns
    ]

    # These can happen for DELETE rows.
    # Add them using the target data type.
    for col_name in missing_target_columns:

        field = next(

            (
                f
                for f in target_schema
                if f.name == col_name
            ),

            None
        )

        if field is not None:

            df = df.withColumn(

                col_name,

                F.lit(None).cast(
                    field.dataType
                )
            )

    # ---------------------------------------------------------------
    # Rename source PK columns
    #
    # Example:
    #
    # order_id
    #
    # becomes:
    #
    # _merge_order_id
    # ---------------------------------------------------------------

    source_df = df

    for pk in primary_key:

        source_df = source_df.withColumnRenamed(

            pk,

            f"_merge_{pk}"
        )

    # ---------------------------------------------------------------
    # Materialize the source before it feeds the MERGE.
    #
    # `source_df`'s lineage still carries non-deterministic
    # expressions from upstream (e.g. F.input_file_name() used
    # to populate `_source_file` in validate_and_split()).
    #
    # Iceberg's MERGE INTO rewrite plans an EXISTS-based
    # cardinality check against the source relation, and Spark
    # refuses to fold a non-deterministic expression into that
    # check — hence:
    #
    #   INVALID_NON_DETERMINISTIC_EXPRESSIONS
    #   "(order_id = _merge_order_id)", "exists(order_id)"
    #
    # localCheckpoint(eager=True) breaks the lineage: it forces
    # full evaluation now and hands MERGE a plain materialized
    # relation with no non-deterministic expressions left in it.
    # (No checkpoint directory needed — it uses executor local
    # storage. Use `.checkpoint(eager=True)` with
    # sc.setCheckpointDir(...) instead if you need it durable /
    # HDFS-backed rather than local-disk.)
    # ---------------------------------------------------------------

    source_df = source_df.localCheckpoint(
        eager=True
    )

    # ---------------------------------------------------------------
    # Build unique temporary view
    # ---------------------------------------------------------------

    temp_view = (

        f"merge_src_"
        f"{table_name}_"
        f"{datetime.now(timezone.utc).strftime('%H%M%S%f')}"
    )

    source_df.createOrReplaceTempView(
        temp_view
    )

    # ---------------------------------------------------------------
    # Build deterministic MERGE condition
    # ---------------------------------------------------------------

    merge_condition = build_merge_condition(

        "target",

        "source",

        primary_key
    )

    # ---------------------------------------------------------------
    # Target columns for UPDATE / INSERT
    #
    # Do NOT include _cdc_op because it is
    # metadata only and is not stored physically.
    #
    # Also use the target schema so we don't
    # accidentally insert temporary merge columns.
    # ---------------------------------------------------------------

    merge_columns = [

        c

        for c in target_columns

        if c in df.columns
    ]

    # ---------------------------------------------------------------
    # UPDATE SET
    # ---------------------------------------------------------------

    update_assignments = []

    for col_name in merge_columns:

        if col_name in primary_key:
            continue

        update_assignments.append(

            f"target.`{col_name}` = "
            f"source.`{col_name}`"
        )

    # ---------------------------------------------------------------
    # INSERT expressions
    #
    # PK target column:
    #
    #     order_id
    #
    # gets:
    #
    #     source._merge_order_id
    #
    # Non-PK columns retain their names.
    # ---------------------------------------------------------------

    insert_columns = ", ".join(

        f"`{c}`"

        for c in merge_columns
    )

    insert_values_list = []

    for col_name in merge_columns:

        if col_name in primary_key:

            insert_values_list.append(

                f"source.`_merge_{col_name}`"
            )

        else:

            insert_values_list.append(

                f"source.`{col_name}`"
            )

    insert_values = ", ".join(
        insert_values_list
    )

    # ---------------------------------------------------------------
    # Make sure UPDATE has something to update.
    #
    # This is relevant for a table consisting
    # only of its PK.
    # ---------------------------------------------------------------

    update_clause = ""

    if update_assignments:

        update_clause = (
            "THEN UPDATE SET "
            +
            ", ".join(
                update_assignments
            )
        )

    # ---------------------------------------------------------------
    # MERGE SQL
    # ---------------------------------------------------------------

    if update_clause:

        merge_sql = f"""

            MERGE INTO
            {full_table} AS target

            USING
            {temp_view} AS source

            ON
            {merge_condition}

            WHEN MATCHED
                 AND source.`_cdc_op` = 'D'

            THEN DELETE

            WHEN MATCHED
                 AND source.`_cdc_op`
                 IN ('U', 'I')

            {update_clause}

            WHEN NOT MATCHED
                 AND source.`_cdc_op`
                 IN ('I', 'U')

            THEN INSERT (
                {insert_columns}
            )

            VALUES (
                {insert_values}
            )
        """

    else:

        merge_sql = f"""

            MERGE INTO
            {full_table} AS target

            USING
            {temp_view} AS source

            ON
            {merge_condition}

            WHEN MATCHED
                 AND source.`_cdc_op` = 'D'

            THEN DELETE

            WHEN NOT MATCHED
                 AND source.`_cdc_op`
                 IN ('I', 'U')

            THEN INSERT (
                {insert_columns}
            )

            VALUES (
                {insert_values}
            )
        """

    print(
        f"  🔑 MERGE condition: "
        f"{merge_condition}"
    )

    print(
        f"  🔀 Executing MERGE for "
        f"{table_name}"
    )

    spark.sql(
        merge_sql
    )

    print(
        f"  ✅ [{table_name}] "
        f"Iceberg MERGE completed."
    )


# ═══════════════════════════════════════════════════════════════════
# SECTION 11 — ERROR WRITER
# ═══════════════════════════════════════════════════════════════════

def write_errors(
    df: DataFrame,
    table_name: str
):

    df_cached = df.cache()

    cnt = df_cached.count()

    if cnt == 0:

        df_cached.unpersist()

        print(
            f"  ✅ [{table_name}] "
            f"No error records."
        )

        return

    (
        df_cached

        .write

        .mode("append")

        .partitionBy(
            "_error_date"
        )

        .parquet(
            f"{ERROR_BASE}"
            f"{table_name}/"
        )
    )

    df_cached.unpersist()

    print(
        f"  ❌ [{table_name}] "
        f"{cnt} error records written."
    )


# ═══════════════════════════════════════════════════════════════════
# SECTION 13 — MAIN PIPELINE
# ═══════════════════════════════════════════════════════════════════

print(
    "\n"
    + "═" * 60
)

print(
    "  E-Commerce Bronze → Silver"
)

print(
    "  Apache Iceberg Incremental CDC Pipeline"
)

print(
    f"  Run: {RUN_TIMESTAMP}"
)

print(
    "═" * 60
)


# ---------------------------------------------------------------
# Load checkpoint
# ---------------------------------------------------------------

checkpoints = load_checkpoint()

new_checkpoints = dict(
    checkpoints
)

silver_dfs = {}


# ═══════════════════════════════════════════════════════════════════
# PROCESS TABLES
# ═══════════════════════════════════════════════════════════════════

for table_name in LOAD_ORDER:

    print(
        f"\n{'─' * 60}\n"
        f"  Processing: {table_name}\n"
        f"{'─' * 60}"
    )

    config = TABLE_CONFIGS[
        table_name
    ]

    last_ts = checkpoints.get(
        table_name,
        ""
    )

    new_files = get_new_files(

        table_name,

        last_ts
    )

    # ---------------------------------------------------------------
    # No new files
    # ---------------------------------------------------------------

    if not new_files:

        print(

            f"  ⏭️ No new files since "
            f"[{last_ts or 'FIRST RUN'}]."
        )

        # Load existing Silver table for downstream FK validation.
        if table_name not in silver_dfs:

            try:

                silver_dfs[table_name] = (
                    spark.table(
                        iceberg_table_name(
                            table_name
                        )
                    )
                )

            except Exception as e:  # noqa: BLE001
                print(f"  ❌ Error loading existing table {table_name}: {e}")

        continue

    print(
        f"  📂 {len(new_files)} "
        f"new file(s) detected"
    )

    # ---------------------------------------------------------------
    # Read Bronze
    # ---------------------------------------------------------------

    raw_df = (

        spark.read

        .parquet(
            *new_files
        )

        .withColumn(
            "_run_ts",
            F.lit(RUN_TIMESTAMP)
        )

        .withColumn(
            "_source_file",
            F.input_file_name()
        )
    )

    # ═══════════════════════════════════════════════════════════════
    # CDC OPERATION NORMALIZATION
    # ═══════════════════════════════════════════════════════════════

    cdc_candidates = [

        "Op",

        "op",

        "_op",

        "operation",

        "operation_type"
    ]

    cdc_col = next(

        (
            c

            for c in cdc_candidates

            if c in raw_df.columns
        ),

        None
    )

    if cdc_col:

        raw_df = raw_df.withColumn(

            "_cdc_op",

            F.upper(

                F.trim(

                    F.col(
                        cdc_col
                    ).cast("string")
                )
            )
        )

        if cdc_col != "_cdc_op":

            raw_df = raw_df.drop(
                cdc_col
            )

    else:

        print(

            f"  ℹ️ [{table_name}] "
            f"No CDC operation column "
            f"found — treating rows as UPSERT."
        )

        raw_df = raw_df.withColumn(

            "_cdc_op",

            F.lit("U")
        )

    # ---------------------------------------------------------------
    # Normalize invalid / blank CDC operations
    # ---------------------------------------------------------------

    raw_df = raw_df.withColumn(

        "_cdc_op",

        F.when(

            F.col("_cdc_op").isin(
                "I",
                "U",
                "D"
            ),

            F.col("_cdc_op")

        ).otherwise(

            F.lit("U")
        )
    )

    # ═══════════════════════════════════════════════════════════════
    # SPLIT DELETE / UPSERT
    # ═══════════════════════════════════════════════════════════════

    delete_df = raw_df.filter(

        F.col("_cdc_op") == "D"
    )

    upsert_df = raw_df.filter(

        F.col("_cdc_op").isin(
            "I",
            "U"
        )
    )

    # ═══════════════════════════════════════════════════════════════
    # STEP 1 — CORE VALIDATION
    # ═══════════════════════════════════════════════════════════════

    clean_df, error_df = (
        validate_and_split(

            upsert_df,

            config,

            table_name
        )
    )

    # ═══════════════════════════════════════════════════════════════
    # STEP 2 — FOREIGN KEY VALIDATION
    # ═══════════════════════════════════════════════════════════════

    if config.get("fk_refs"):

        (
            clean_df,

            fk_error_df,

            silver_dfs

        ) = validate_foreign_keys(

            clean_df,

            config,

            table_name,

            silver_dfs
        )

        error_df = error_df.unionByName(

            fk_error_df,

            allowMissingColumns=True
        )

    # ═══════════════════════════════════════════════════════════════
    # STEP 3 — TABLE TRANSFORMATION
    # ═══════════════════════════════════════════════════════════════

    clean_df = apply_table_transformations(

        clean_df,

        table_name
    )

    # ═══════════════════════════════════════════════════════════════
    # STEP 4 — DELETE RECORDS
    # ═══════════════════════════════════════════════════════════════

    if delete_df.limit(1).count() > 0:

        pk_columns = config[
            "primary_key"
        ]

        # -----------------------------------------------------------
        # Validate DELETE PK columns
        # -----------------------------------------------------------

        missing_delete_pk = [

            c

            for c in pk_columns

            if c not in delete_df.columns
        ]

        if missing_delete_pk:

            raise ValueError(

                f"[{table_name}] DELETE record "
                f"is missing PK columns: "
                f"{missing_delete_pk}"
            )

        # -----------------------------------------------------------
        # Only PK + CDC metadata initially
        # -----------------------------------------------------------

        delete_df = (

            delete_df

            .select(

                *[
                    F.col(c)
                    for c in pk_columns
                ],

                F.col(
                    "_cdc_op"
                ),

                F.col(
                    "_run_ts"
                ),

                F.col(
                    "_source_file"
                )
            )
        )

        # -----------------------------------------------------------
        # Match target schema.
        # -----------------------------------------------------------

        if iceberg_table_exists(
            table_name
        ):

            target_schema = (

                spark.table(

                    iceberg_table_name(
                        table_name
                    )

                ).schema
            )

            target_columns = [

                field.name

                for field in target_schema
            ]

            for col_name in target_columns:

                if col_name not in (
                    delete_df.columns
                ):

                    field = next(

                        (

                            f

                            for f
                            in target_schema

                            if f.name == col_name

                        ),

                        None
                    )

                    if field:

                        delete_df = (

                            delete_df

                            .withColumn(

                                col_name,

                                F.lit(
                                    None
                                ).cast(
                                    field.dataType
                                )
                            )
                        )

            # Keep target columns + CDC.
            delete_df = (

                delete_df

                .select(

                    *target_columns,

                    F.col("_cdc_op")
                )
            )

        clean_df = clean_df.unionByName(

            delete_df,

            allowMissingColumns=True
        )

    # ═══════════════════════════════════════════════════════════════
    # STEP 5 — ICEBERG MERGE
    # ═══════════════════════════════════════════════════════════════

    write_silver_iceberg(

        clean_df,

        table_name,

        config["primary_key"]
    )

    # ═══════════════════════════════════════════════════════════════
    # STEP 6 — WRITE VALIDATION ERRORS
    # ═══════════════════════════════════════════════════════════════

    write_errors(

        error_df,

        table_name
    )

    # ═══════════════════════════════════════════════════════════════
    # STEP 7 — LOAD CURRENT SILVER TABLE
    # ═══════════════════════════════════════════════════════════════

    try:

        silver_dfs[table_name] = (

            spark.table(

                iceberg_table_name(
                    table_name
                )
            )
            .cache()
        )

    except Exception as e:  # noqa: BLE001
        print(f"Error loading existing table {table_name}: {e}")
        silver_dfs[table_name] = (
            clean_df.cache()
        )

    # ---------------------------------------------------------------
    # Update checkpoint
    # ---------------------------------------------------------------

    new_checkpoints[
        table_name
    ] = RUN_TIMESTAMP


# ═══════════════════════════════════════════════════════════════════
# SECTION 14 — CLEANUP
# ═══════════════════════════════════════════════════════════════════

for cached_df in silver_dfs.values():

    try:

        cached_df.unpersist()

    except Exception as e:  # noqa: BLE001
        print(f"  ❌ Error unpersisting DataFrame {cached_df}: {e}")


# ═══════════════════════════════════════════════════════════════════
# SECTION 15 — SAVE CHECKPOINT
# ═══════════════════════════════════════════════════════════════════

save_checkpoint(
    new_checkpoints
)


# ═══════════════════════════════════════════════════════════════════
# SECTION 16 — COMPLETE
# ═══════════════════════════════════════════════════════════════════

print(
    "\n"
    + "═" * 60
)

print(
    "Pipeline Complete!"
)

print(
    f"  Tables: "
    f"{list(new_checkpoints.keys())}"
)

print(
    "  Storage: Apache Iceberg"
)

print(
    "  CDC: MERGE INTO"

)

print(
    "  Merge keys: Explicit source "
    "_merge_<primary_key> columns"
)

print(
    "═" * 60
)


job.commit()
