from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.common.schema import (
    EXPECTED_COLUMNS,
    DIMENSION_COLUMNS,
    COLUMN_RENAME_MAP,
)
from src.pandas_engine.transform import LOW_RISK_FILL_UNKNOWN_COLUMNS
from src.pyspark_engine.keys import (
    PANDAS_FLOAT_COLUMNS,
    add_source_row_hash,
    add_business_composite_key,
)
from src.pyspark_engine.cleaning import (
    clean_numeric,
    parse_timestamp,
    parse_date,
    clean_text,
    normalize_text,
    clean_contract_number,
)

def validate_raw_schema(df: DataFrame) -> None:
    """
    Validate raw CSV column names and order
    before transformation.
    """

    actual_columns = df.columns
    expected_columns = list(EXPECTED_COLUMNS)

    if actual_columns != expected_columns:
        missing = [
            name for name in expected_columns
            if name not in actual_columns
        ]

        unexpected = [
            name for name in actual_columns
            if name not in expected_columns
        ]

        raise ValueError(
            "Raw schema validation failed.\n"
            f"Missing columns: {missing}\n"
            f"Unexpected columns: {unexpected}\n"
            f"Column order matches: "
            f"{actual_columns == expected_columns}"
        )


def cast_raw_types(
    df: DataFrame,
    dtype_map: dict[str, str] | None = None,
) -> DataFrame:
    """
    Cast raw columns using Pandas-compatible dtypes.

    dtype_map:
        Optional mapping of column names to Pandas
        dtypes for a specific chunk.

    Without dtype_map, preserve the existing
    Chunk 1 casting behavior.
    """

    # Existing Chunk 1 baseline
    if dtype_map is None:
        dtype_map = {
            "Fiscal Year": "int64",
            "Organization Group Code": "int64",
            "Sub-object Code": "int64",
            "Fund Category Code": "int64",
            "Vouchers Paid": "float64",
            "Vouchers Pending": "float64",
            "Encumbrance Balance": "float64",
            "Vouchers Pending Retainage": "float64",
            "Contract Number": "float64",
        }

    for name, dtype in dtype_map.items():

        if dtype == "int64":
            df = df.withColumn(
                name,
                F.col(name).try_cast("long"),
            )

        elif dtype == "float64":
            df = df.withColumn(
                name,
                F.col(name).try_cast("double"),
            )

        elif dtype == "object":
            # Keep the original string column
            continue

        else:
            raise ValueError(
                f"Unsupported dtype for {name}: {dtype}"
            )

    return df


def transform_keys(
    df: DataFrame,
    dtype_map: dict[str, str] | None = None,
) -> DataFrame:
    """
    Validate schema, cast raw types,
    and generate Pandas-compatible keys.

    dtype_map=None preserves Chunk 1 behavior.
    """

    # 1. Validate raw schema
    validate_raw_schema(df)

    # 2. Cast according to selected dtypes
    df = cast_raw_types(
        df,
        dtype_map=dtype_map,
    )

    # 3. Identify float columns for source hash
    if dtype_map is None:
        float_columns = PANDAS_FLOAT_COLUMNS.copy()
    else:
        float_columns = [
            name
            for name, dtype in dtype_map.items()
            if dtype == "float64"
        ]

    # 4. Generate source hash
    df = add_source_row_hash(
        df,
        float_columns=float_columns,
    )

    # 5. Generate business composite key
    df = add_business_composite_key(df)

    return df


def transform_numeric(
    df: DataFrame,
    dtype_map: dict[str, str] | None = None,
) -> DataFrame:
    """
    Generate keys using chunk-specific dtypes,
    then clean numeric amount columns.
    """

    # Step 1: Schema validation, casting, keys
    df = transform_keys(
        df,
        dtype_map=dtype_map,
    )

    # Step 2: Numeric cleaning
    amount_columns = [
        "Vouchers Paid",
        "Vouchers Pending",
        "Encumbrance Balance",
        "Vouchers Pending Retainage",
    ]

    for name in amount_columns:
        df = df.withColumn(
            name,
            clean_numeric(name),
        )

    return df



def transform_dates(
    df: DataFrame,
    dtype_map: dict[str, str] | None = None,
) -> DataFrame:
    """
    Apply key generation, numeric cleaning,
    and date parsing with chunk-specific dtypes.
    """

    # 1. Forward dtype_map to the previous stage
    df = transform_numeric(
        df,
        dtype_map=dtype_map,
    )

    # 2. Parse timestamp columns
    timestamp_columns = [
        "data_as_of",
        "data_loaded_at",
    ]

    for name in timestamp_columns:
        df = df.withColumn(
            name,
            parse_timestamp(name),
        )

    # 3. Parse purchase order date
    df = df.withColumn(
        "Purchase Order Date",
        parse_date("Purchase Order Date"),
    )

    return df


def transform_text_sample(df: DataFrame) -> DataFrame:
    """
    Apply keys, numeric cleaning, date parsing,
    and sample text cleaning.

    This is an intermediate verification stage.
    """

    # 1. Run existing transformation stages
    df = transform_dates(df)

    # 2. Clean selected text columns
    text_columns = [
        "Department",
        "Program",
        "Fund",
    ]

    for name in text_columns:
        df = df.withColumn(
            name,
            clean_text(
                name,
                fill_unknown=True,
            ),
        )

    return df


def transform_dimensions(
    df: DataFrame,
    dtype_map: dict[str, str] | None = None,
) -> DataFrame:
    """
    Apply existing transformations and clean
    dimension columns using Pandas rules.
    """

    # Step 1: Keys, numeric and date cleaning
    df = transform_dates(
        df,
        dtype_map=dtype_map,
    )

    # Step 2: Dimension cleaning

    for name in DIMENSION_COLUMNS:
        if name in df.columns:

            # Pandas baseline preserves empty strings
            # for Non-Profit Indicator.

            if name == "Non-Profit Indicator":
                df = df.withColumn(
                    name,
                    F.trim(F.col(name).cast("string")),
                )

            else:
                df = df.withColumn(
                    name,
                    clean_text(
                        name,
                        fill_unknown=(
                                name in LOW_RISK_FILL_UNKNOWN_COLUMNS
                        ),
                    ),
                )

    return df


def transform_code_columns(
    df: DataFrame,
    dtype_map: dict[str, str] | None = None,
) -> DataFrame:
    """
    Apply previous transformations and clean
    code columns using Pandas rules.
    """

    # Step 1: Existing transformations
    df = transform_dimensions(
        df,
        dtype_map=dtype_map,
    )

    # Step 2: Clean code columns
    code_columns = [
        "Department Code",
        "Program Code",
        "Character Code",
        "Object Code",
        "Fund Code",
    ]

    for name in code_columns:
        df = df.withColumn(
            name,
            clean_text(
                name,
                fill_unknown=True,
            ),
        )

    return df


def transform_normalized_fields(
    df: DataFrame,
    dtype_map: dict[str, str] | None = None,
) -> DataFrame:
    """
    Apply existing transformations and generate
    normalized fields for searching/grouping.
    """

    # Step 1: Previous transformations
    df = transform_code_columns(
        df,
        dtype_map=dtype_map,
    )

    # Step 2: Generate normalized fields
    df = df.withColumn(
        "department_norm",
        normalize_text(
            "Department",
            fill_value="Unknown",
        ),
    )

    df = df.withColumn(
        "supplier_name_norm",
        normalize_text(
            "Supplier & Other Non-Supplier Payees",
        ),
    )

    df = df.withColumn(
        "fund_category_norm",
        normalize_text(
            "Fund Category",
            fill_value="Unknown",
        ),
    )

    return df


def transform_contract_number(
    df: DataFrame,
    dtype_map: dict[str, str] | None = None,
) -> DataFrame:
    """
    Apply previous transformations and clean
    Contract Number as a string identifier.
    """

    # Step 1: Existing transformations
    df = transform_normalized_fields(
        df,
        dtype_map=dtype_map,
    )

    # Step 2: Clean Contract Number
    df = df.withColumn(
        "Contract Number",
        clean_contract_number("Contract Number"),
    )

    return df


def transform_fiscal_year(
    df: DataFrame,
    dtype_map: dict[str, str] | None = None,
) -> DataFrame:
    """
    Apply existing transformations and normalize
    Fiscal Year as a nullable integer.
    """

    # Step 1: Existing transformations
    df = transform_contract_number(
        df,
        dtype_map=dtype_map,
    )

    # Step 2: Convert Fiscal Year to nullable bigint
    df = df.withColumn(
        "Fiscal Year",
        F.col("Fiscal Year").try_cast("long"),
    )

    return df


def transform_rename_columns(
    df: DataFrame,
    dtype_map: dict[str, str] | None = None,
) -> DataFrame:
    """
    Apply previous transformations and rename
    raw columns to Silver snake_case names.
    """

    # Step 1: Existing transformations
    df = transform_fiscal_year(
        df,
        dtype_map=dtype_map,
    )

    # Step 2: Rename columns using shared mapping
    renamed_columns = [
        COLUMN_RENAME_MAP.get(name, name)
        for name in df.columns
    ]

    # Ensure no duplicate names after renaming
    if len(renamed_columns) != len(set(renamed_columns)):
        raise ValueError(
            "Duplicate column names detected after renaming."
        )

    return df.toDF(*renamed_columns)


def transform_missing_flags(
    df: DataFrame,
    dtype_map: dict[str, str] | None = None,
) -> DataFrame:
    """
    Apply existing transformations and add
    missing-value quality flags.
    """

    # Step 1: Existing transformations + renaming
    df = transform_rename_columns(
        df,
        dtype_map=dtype_map,
    )

    # Step 2: Missing department
    df = df.withColumn(
        "is_missing_department",
        F.col("department").isNull(),
    )

    # Step 3: Missing purchase order date
    df = df.withColumn(
        "is_missing_purchase_order_date",
        F.col("purchase_order_date").isNull(),
    )

    return df


def transform_financial_flags(
    df: DataFrame,
    dtype_map: dict[str, str] | None = None,
) -> DataFrame:
    """
    Apply existing transformations and add
    financial quality flags.
    """

    # Step 1: Existing transformations
    df = transform_missing_flags(
        df,
        dtype_map=dtype_map,
    )

    paid = F.col("vouchers_paid")

    # Step 2: Negative payment flag
    df = df.withColumn(
        "is_negative_paid",
        F.coalesce(paid < 0, F.lit(False)),
    )

    # Step 3: Large payment flags
    thresholds = {
        "is_large_paid_1m": 1_000_000,
        "is_large_paid_10m": 10_000_000,
        "is_large_paid_100m": 100_000_000,
        "is_large_paid_1b": 1_000_000_000,
    }

    for flag_name, threshold in thresholds.items():
        df = df.withColumn(
            flag_name,
            F.coalesce(
                F.abs(paid) > threshold,
                F.lit(False),
            ),
        )

    return df


def transform_po_date_fields(
    df: DataFrame,
    dtype_map: dict[str, str] | None = None,
) -> DataFrame:
    """
    Apply existing transformations and derive
    purchase order year and month.
    """

    # Step 1: Previous transformations
    df = transform_financial_flags(
        df,
        dtype_map=dtype_map,
    )

    # Step 2: Purchase order year
    df = df.withColumn(
        "po_year",
        F.year(F.col("purchase_order_date")),
    )

    # Step 3: Purchase order month (YYYY-MM)
    df = df.withColumn(
        "po_month",
        F.date_format(
            F.col("purchase_order_date"),
            "yyyy-MM",
        ),
    )

    return df


def transform_business_flags(
    df: DataFrame,
    dtype_map: dict[str, str] | None = None,
) -> DataFrame:
    """
    Apply existing transformations and add
    the final two business quality flags.
    """

    # Step 1: Existing transformations (47 columns)
    df = transform_po_date_fields(
        df,
        dtype_map=dtype_map,
    )

    # Step 2: Fiscal year mismatch
    df = df.withColumn(
        "is_fiscal_year_mismatch",
        F.coalesce(
            F.col("purchase_order_date").isNotNull()
            & F.col("po_year").isNotNull()
            & (
                F.col("fiscal_year")
                != F.col("po_year")
            ),
            F.lit(False),
        ),
    )

    # Step 3: Non-profit indicator
    df = df.withColumn(
        "is_non_profit",
        F.coalesce(
            F.upper(
                F.col("non_profit_indicator")
            ) == "X",
            F.lit(False),
        ),
    )

    return df
