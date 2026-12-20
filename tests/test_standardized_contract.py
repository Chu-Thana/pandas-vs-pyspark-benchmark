from collections import Counter

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.pandas_engine.transform import transform_chunk
from src.pyspark_engine.transform import transform_business_flags
from tests.test_all_chunks_equivalence import (
    TIMESTAMP_COLUMNS,
    records_counter,
)

RAW_PATH = "data/raw/vendor_payments.csv"
SAMPLE_SIZE = 100_000

INPUT_DTYPES = {
    "Purchase Order": object,
    "Fund Category Code": object,
}


def main():
    print("=== Standardized Contract Equivalence ===")

    raw = pd.read_csv(
        RAW_PATH,
        nrows=SAMPLE_SIZE,
        encoding="utf-8-sig",
        low_memory=False,
        dtype=INPUT_DTYPES,
    )

    dtype_map = {
        name: str(dtype)
        for name, dtype in raw.dtypes.items()
    }

    pandas_result = transform_chunk(raw.copy())
    columns = list(pandas_result.columns)

    spark = (
        SparkSession.builder
        .appName("StandardizedContractEquivalence")
        .master("local[4]")
        .config(
            "spark.sql.session.timeZone",
            "Asia/Bangkok",
        )
        .getOrCreate()
    )

    try:
        spark_raw = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .option("escape", '"')
            .csv(RAW_PATH)
            .limit(SAMPLE_SIZE)
        )

        spark_result = transform_business_flags(
            spark_raw,
            dtype_map=dtype_map,
        )

        if set(columns) != set(spark_result.columns):
            print("FAIL_SCHEMA")
            print("Pandas columns:", columns)
            print("PySpark columns:", spark_result.columns)
            return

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

        spark_rows = spark_result.select(
            *select_columns
        ).collect()

        spark_records = records_counter(
            spark_rows,
            columns,
        )

        matching = sum(
            (pandas_records & spark_records).values()
        )

        passed = pandas_records == spark_records

        print("\n=== Results ===")
        print("Pandas Rows:", len(pandas_result))
        print("PySpark Rows:", len(spark_rows))
        print("Output Columns:", len(columns))
        print("Matching Records:", matching)
        print("Status:", "PASS" if passed else "FAIL")

        if not passed:
            pandas_only = pandas_records - spark_records
            spark_only = spark_records - pandas_records

            print(
                "Pandas-only:",
                sum(pandas_only.values()),
            )
            print(
                "PySpark-only:",
                sum(spark_only.values()),
            )

            for label, differences in [
                ("Pandas", pandas_only),
                ("PySpark", spark_only),
            ]:
                if differences:
                    example, count = next(
                        iter(differences.items())
                    )
                    print(
                        f"{label} example count:",
                        count,
                    )
                    for name, value in zip(columns, example):
                        print(f"  {name}: {value!r}")

        if not passed:
            raise AssertionError(
                "Standardized contract outputs differ"
            )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
