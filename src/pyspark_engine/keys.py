
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.common.schema import (
    EXPECTED_COLUMNS,
    BUSINESS_COMPOSITE_KEY_COLUMNS,
)


PANDAS_FLOAT_COLUMNS = [
    "Vouchers Paid",
    "Vouchers Pending",
    "Encumbrance Balance",
    "Vouchers Pending Retainage",
    "Contract Number",
]


def normalize_float_for_hash(column_name: str):
    """
    Approximate Pandas float-to-string formatting
    for the benchmark dataset.

    Not guaranteed for every IEEE-754 float.
    """
    value = F.col(column_name)

    fixed = F.format_string("%.15f", value)

    without_zeros = F.regexp_replace(
        fixed,
        "0+$",
        "",
    )

    normalized = F.regexp_replace(
        without_zeros,
        r"\.$",
        ".0",
    )

    return F.when(
        value.isNull(),
        F.lit("<NULL>"),
    ).otherwise(normalized)



def add_source_row_hash(
    df: DataFrame,
    float_columns: list[str] | None = None,
) -> DataFrame:
    """
    Generate source hash using Pandas-compatible
    normalization for the selected float columns.
    """

    if float_columns is None:
        float_columns = PANDAS_FLOAT_COLUMNS

    normalized_columns = []

    for name in EXPECTED_COLUMNS:
        if name in float_columns:
            normalized = normalize_float_for_hash(name)
        else:
            normalized = F.coalesce(
                F.trim(F.col(name).cast("string")),
                F.lit("<NULL>"),
            )

        normalized_columns.append(normalized)

    return df.withColumn(
        "source_row_hash",
        F.md5(
            F.concat_ws("||", *normalized_columns)
        ),
    )


def add_business_composite_key(df: DataFrame) -> DataFrame:
    """
    Generate business_composite_key from
    the original raw business key columns.

    Expects Pandas-equivalent numeric types
    before calling this function.
    """
    normalized_columns = []

    for name in BUSINESS_COMPOSITE_KEY_COLUMNS:

        if name in PANDAS_FLOAT_COLUMNS:
            normalized = normalize_float_for_hash(name)

        else:
            normalized = F.coalesce(
                F.trim(F.col(name).cast("string")),
                F.lit("<NULL>"),
            )

        normalized_columns.append(normalized)

    return df.withColumn(
        "business_composite_key",
        F.concat_ws("||", *normalized_columns),
    )
