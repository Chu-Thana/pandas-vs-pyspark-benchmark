from collections import Counter
from pathlib import Path

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.common.schema import EXPECTED_COLUMNS
from src.pandas_engine.transform import transform_chunk
from src.pyspark_engine.transform import transform_business_flags


RAW_PATH = "data/raw/vendor_payments.csv"
CHUNK_SIZE = 100_000
SAMPLE_SIZE = 100_000
# None = validate every chunk
# Example: {1, 4} = validate only chunks 1 and 4
SELECTED_CHUNKS = None


TEMP_DIR = Path("data/output/validation_temp")
TEMP_DIR.mkdir(parents=True, exist_ok=True)

TIMESTAMP_COLUMNS = {
    "data_as_of",
    "data_loaded_at",
}


def normalize(name, value):
    if pd.isna(value):
        return None

    if name == "po_year":
        return str(int(value))

    if str(value) in ("True", "False"):
        return str(value).lower()

    if isinstance(value, float):
        return str(float(value))

    return str(value)


def records_counter(rows, columns):
    return Counter(
        tuple(
            normalize(name, value)
            for name, value in zip(columns, row)
        )
        for row in rows
    )


def main():
    spark = (
        SparkSession.builder
        .appName("AllChunksEquivalence")
        .master("local[1]")
        .config(
            "spark.sql.session.timeZone",
            "Asia/Bangkok",
        )
        .getOrCreate()
    )

    results = []

    try:
        reader = pd.read_csv(
            RAW_PATH,
            chunksize=CHUNK_SIZE,
            low_memory=False,
        )

        for chunk_number, chunk in enumerate(
            reader,
            start=1,
        ):

            if (
                    SELECTED_CHUNKS is not None
                    and chunk_number not in SELECTED_CHUNKS
            ):
                continue

            sample = chunk.sample(
                n=min(SAMPLE_SIZE, len(chunk)),
                random_state=42,
            ).copy()

            dtype_map = {
                name: str(dtype)
                for name, dtype in chunk.dtypes.items()
            }

            pandas_result = transform_chunk(
                sample.copy()
            )

            temp_path = TEMP_DIR / (
                f"chunk_{chunk_number:03d}.csv"
            )

            try:
                sample[EXPECTED_COLUMNS].to_csv(
                    temp_path,
                    index=False,
                )

                raw_df = (
                    spark.read
                    .option("header", True)
                    .option("inferSchema", False)
                    .option("escape", '"')
                    .csv(str(temp_path))
                )

                spark_result = transform_business_flags(
                    raw_df,
                    dtype_map=dtype_map,
                )

                columns = list(pandas_result.columns)

                columns_match = (
                    set(columns)
                    == set(spark_result.columns)
                )

                if not columns_match:
                    results.append({
                        "chunk": chunk_number,
                        "rows": len(sample),
                        "matching": 0,
                        "status": "FAIL_SCHEMA",
                    })
                    print(
                        f"Chunk {chunk_number:02d}: "
                        "FAIL_SCHEMA"
                    )
                    continue

                select_columns = [
                    F.date_format(
                        F.col(name),
                        "yyyy-MM-dd HH:mm:ss",
                    ).alias(name)
                    if name in TIMESTAMP_COLUMNS
                    else F.col(name)
                    for name in columns
                ]

                pandas_records = records_counter(
                    pandas_result[columns].itertuples(
                        index=False,
                        name=None,
                    ),
                    columns,
                )

                spark_records = records_counter(
                    spark_result.select(
                        *select_columns
                    ).collect(),
                    columns,
                )

                matching = sum(
                    (pandas_records & spark_records).values()
                )

                passed = (
                        pandas_records == spark_records
                        and len(columns) == 49
                )

                status = "PASS" if passed else "FAIL_DATA"

                # Display mismatch details only after 'passed' is defined
                if not passed:
                    pandas_only = pandas_records - spark_records
                    spark_only = spark_records - pandas_records

                    print("\n=== Mismatch Details ===")
                    print("Pandas-only:", sum(pandas_only.values()))
                    print("PySpark-only:", sum(spark_only.values()))

                    print("\n=== Pandas-only Records ===")
                    for record, count in list(pandas_only.items())[:5]:
                        print("Count:", count)
                        print(dict(zip(columns, record)))

                    print("\n=== PySpark-only Records ===")
                    for record, count in list(spark_only.items())[:5]:
                        print("Count:", count)
                        print(dict(zip(columns, record)))

                status = (
                    "PASS" if passed else "FAIL_DATA"
                )

                results.append({
                    "chunk": chunk_number,
                    "rows": len(sample),
                    "matching": matching,
                    "status": status,
                })

                print(
                    f"Chunk {chunk_number:02d}: "
                    f"{matching}/{len(sample)} "
                    f"{status}"
                )

            finally:
                temp_path.unlink(missing_ok=True)

    finally:
        spark.stop()

    print("\n=== Validation Summary ===")

    total_rows = sum(
        item["rows"] for item in results
    )
    total_matching = sum(
        item["matching"] for item in results
    )

    passed_chunks = sum(
        item["status"] == "PASS"
        for item in results
    )

    print("Chunks Tested:", len(results))
    print("Passed Chunks:", passed_chunks)
    print("Total Sample Rows:", total_rows)
    print("Matching Rows:", total_matching)


    expected_chunks = (
        34
        if SELECTED_CHUNKS is None
        else len(SELECTED_CHUNKS)
    )

    overall_passed = (
        len(results) == expected_chunks
        and passed_chunks == expected_chunks
        and total_rows == total_matching
    )

    print(
        "Overall Result:",
        "PASS" if overall_passed else "FAIL",
    )


if __name__ == "__main__":
    main()
