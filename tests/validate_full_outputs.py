import csv
import hashlib
import json
import os
import subprocess
import tempfile
from datetime import datetime
from decimal import Decimal, InvalidOperation
from itertools import zip_longest
from pathlib import Path
from zoneinfo import ZoneInfo


RUN_ID = (
    "3354965_nolimit_"
    "20261220_152923_651397"
)

BASE = Path("data/output/repeated") / RUN_ID
PANDAS_FILE = BASE / "pandas/round_1.csv"
SPARK_DIR = BASE / "pyspark/round_1"

EXPECTED_ROWS = 3_354_965
EXPECTED_COLUMNS = 49

TIMESTAMP_COLUMNS = {
    "data_as_of",
    "data_loaded_at",
}

TIMEZONE = ZoneInfo("Asia/Bangkok")


BOOLEAN_COLUMNS = {
    "is_missing_department",
    "is_missing_purchase_order_date",
    "is_negative_paid",
    "is_large_paid_1m",
    "is_large_paid_10m",
    "is_large_paid_100m",
    "is_large_paid_1b",
    "is_fiscal_year_mismatch",
    "is_non_profit",
}

NUMERIC_COLUMNS = {
    "po_year",
    "vouchers_paid",
    "vouchers_pending",
    "encumbrance_balance",
    "vouchers_pending_retainage",
    "contract_number",
}


def normalize(column, value):
    if value == "":
        return ""

    if column in TIMESTAMP_COLUMNS:
        dt = datetime.fromisoformat(value)

        if dt.tzinfo is not None:
            dt = dt.astimezone(TIMEZONE)

        return dt.replace(tzinfo=None).isoformat(
            sep=" ",
            timespec="microseconds",
        )

    if column in BOOLEAN_COLUMNS:
        text = value.lower()

        if text not in {"true", "false"}:
            raise ValueError(
                f"Invalid boolean: {column}={value!r}"
            )

        return text

    if column in NUMERIC_COLUMNS:
        try:
            number = Decimal(value)
        except InvalidOperation as exc:
            raise ValueError(
                f"Invalid numeric value: "
                f"{column}={value!r}"
            ) from exc

        if not number.is_finite():
            raise ValueError(
                f"Non-finite numeric: "
                f"{column}={value!r}"
            )

        return str(number.normalize())

    return value


def file_rows(path):
    with path.open(
        "r",
        newline="",
        encoding="utf-8-sig",
    ) as f:
        reader = csv.DictReader(f)
        columns = reader.fieldnames

        if columns is None:
            raise ValueError(f"Missing CSV header: {path}")

        if len(columns) != EXPECTED_COLUMNS:
            raise ValueError(
                f"Expected {EXPECTED_COLUMNS} columns "
                f"in {path}, got {len(columns)}"
            )

        if len(set(columns)) != len(columns):
            raise ValueError(f"Duplicate column names: {path}")

        for row in reader:
            if None in row:
                raise ValueError(
                    f"Extra CSV fields detected: {path}"
                )

            yield columns, row


def create_hash_file(paths, output, expected_schema=None):
    total = 0
    schema = expected_schema

    with output.open("w", encoding="ascii") as dest:
        for path in paths:
            print(f"Reading: {path}", flush=True)

            for columns, row in file_rows(path):
                if schema is None:
                    schema = sorted(columns)
                elif set(columns) != set(schema):
                    raise ValueError(
                        f"Column mismatch in {path}"
                    )

                values = [
                    normalize(column, row[column])
                    for column in schema
                ]

                payload = json.dumps(
                    values,
                    ensure_ascii=False,
                    separators=(",", ":"),
                )

                digest = hashlib.sha256(
                    payload.encode("utf-8")
                ).hexdigest()

                dest.write(digest + "\n")
                total += 1

                if total % 500_000 == 0:
                    print(
                        f"  Processed {total:,} rows",
                        flush=True,
                    )

    return total, schema


def sort_hashes(source, target, temp_dir):
    env = os.environ.copy()
    env["LC_ALL"] = "C"

    subprocess.run(
        [
            "sort",
            "-S", "256M",
            "-T", str(temp_dir),
            str(source),
            "-o", str(target),
        ],
        check=True,
        env=env,
    )


def compare_sorted(left, right):
    mismatches = 0
    examples = []

    with left.open("r", encoding="ascii") as a, \
         right.open("r", encoding="ascii") as b:

        for index, (x, y) in enumerate(
            zip_longest(a, b),
            start=1,
        ):
            if x != y:
                mismatches += 1
                if len(examples) < 5:
                    examples.append(index)

    return mismatches, examples


def main():
    if not PANDAS_FILE.is_file():
        raise FileNotFoundError(PANDAS_FILE)

    if not (SPARK_DIR / "_SUCCESS").is_file():
        raise FileNotFoundError(
            SPARK_DIR / "_SUCCESS"
        )

    spark_files = sorted(
        SPARK_DIR.glob("part-*.csv")
    )

    if not spark_files:
        raise ValueError("No Spark CSV parts found")

    print("=== Full Dataset Correctness ===")
    print("Pandas files: 1")
    print("Spark parts:", len(spark_files))

    with tempfile.TemporaryDirectory(
        prefix="full_validation_"
    ) as temp:
        work = Path(temp)

        pandas_hash = work / "pandas.hash"
        spark_hash = work / "spark.hash"

        pandas_rows, columns = create_hash_file(
            [PANDAS_FILE],
            pandas_hash,
        )

        spark_rows, spark_columns = create_hash_file(
            spark_files,
            spark_hash,
            expected_schema=columns,
        )

        assert columns == spark_columns
        assert len(columns) == EXPECTED_COLUMNS

        print("\n=== Sorting Hashes ===")

        pandas_sorted = work / "pandas.sorted"
        spark_sorted = work / "spark.sorted"

        sort_hashes(pandas_hash, pandas_sorted, work)
        sort_hashes(spark_hash, spark_sorted, work)

        print("=== Comparing Records ===")
        mismatches, examples = compare_sorted(
            pandas_sorted,
            spark_sorted,
        )

        passed = (
            pandas_rows == EXPECTED_ROWS
            and spark_rows == EXPECTED_ROWS
            and mismatches == 0
        )

        print("\n=== Validation Summary ===")
        print("Pandas Rows:", f"{pandas_rows:,}")
        print("PySpark Rows:", f"{spark_rows:,}")
        print("Columns:", len(columns))
        print("Sorted Hash Mismatches:", mismatches)
        print("Mismatch Positions:", examples)
        print(
            "Status:",
            "PASS" if passed else "FAIL",
        )

        if not passed:
            raise AssertionError(
                "Full dataset outputs differ"
            )


if __name__ == "__main__":
    main()
