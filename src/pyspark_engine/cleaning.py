from pyspark.sql import Column
from pyspark.sql import functions as F


def clean_numeric(column_name: str) -> Column:
    """
    Convert raw numeric strings to DoubleType.

    - Remove commas and dollar signs
    - Convert accounting parentheses to negatives
    - Invalid or missing values become NULL
    """

    value = F.trim(F.col(column_name).cast("string"))

    # Remove commas and dollar signs
    value = F.regexp_replace(
        value,
        r"[,$]",
        "",
    )

    # Convert accounting negatives
    value = F.regexp_replace(
        value,
        r"^\((.*)\)$",
        "-$1",
    )

    # Safe numeric conversion
    return value.try_cast("double")


def parse_timestamp(column_name: str) -> Column:
    """
    Parse timestamp using the raw dataset format.
    Invalid values become NULL.
    """
    return F.try_to_timestamp(
        F.col(column_name),
        F.lit("yyyy/MM/dd hh:mm:ss a"),
    )


def parse_date(column_name: str) -> Column:
    """
    Parse date using the raw dataset format.
    Invalid values become NULL.
    """
    return F.try_to_date(
        F.col(column_name),
        "yyyy/MM/dd",
    )


def clean_text(
    column_name: str,
    fill_unknown: bool = False,
) -> Column:
    """
    Trim whitespace and optionally replace
    NULL values with 'Unknown'.
    """
    value = F.trim(
        F.col(column_name).cast("string")
    )

    if fill_unknown:
        value = F.coalesce(
            value,
            F.lit("Unknown"),
        )

    return value


def normalize_text(
    column_name: str,
    fill_value: str | None = None,
) -> Column:
    """
    Trim, lowercase, and optionally fill NULL
    values to match Pandas normalization.
    """

    value = F.trim(
        F.col(column_name).cast("string")
    )

    if fill_value is not None:
        value = F.coalesce(
            value,
            F.lit(fill_value),
        )

    return F.lower(value)



def clean_contract_number(column_name: str) -> Column:
    """
    Convert contract numbers to plain string IDs.

    Examples:
    1000001664.0 -> "1000001664"
    12345.0      -> "12345"
    NULL         -> NULL
    """

    value = F.col(column_name)

    # Convert numeric values to fixed-point strings
    formatted = F.format_string("%.15f", value)

    # Remove trailing decimal zeros
    without_zeros = F.regexp_replace(
        formatted,
        r"0+$",
        "",
    )

    # Remove trailing decimal point
    cleaned = F.regexp_replace(
        without_zeros,
        r"\.$",
        "",
    )

    return F.when(
        value.isNull(),
        F.lit(None).cast("string"),
    ).otherwise(cleaned)


