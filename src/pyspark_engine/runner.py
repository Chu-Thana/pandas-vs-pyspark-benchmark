from pathlib import Path
from time import perf_counter

from pyspark.sql import SparkSession

from src.pyspark_engine.transform import (
    transform_business_flags,
)


def run_pyspark_pipeline(
    input_file: Path,
    output_dir: Path,
    max_rows: int | None = 100,
    dtype_map: dict[str, str] | None = None,
) -> dict:
    """
    Run PySpark pipeline with stage-level timing.
    """

    if not input_file.exists():
        raise FileNotFoundError(
            f"Input file not found: {input_file}"
        )

    if max_rows is not None and max_rows <= 0:
        raise ValueError(
            "max_rows must be greater than zero"
        )

    output_dir.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    timings = {}
    pipeline_start = perf_counter()

    # Stage 1: Spark Startup
    start = perf_counter()

    spark = (
        SparkSession.builder
        .appName("PandasVsPySparkBenchmark")
        .master("local[4]")
        .config(
            "spark.sql.session.timeZone",
            "Asia/Bangkok",
        )
        .getOrCreate()
    )

    timings["spark_startup"] = perf_counter() - start

    try:
        # Stage 2: Read Setup
        start = perf_counter()

        raw_df = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .option("escape", '"')
            .csv(str(input_file))
        )

        if max_rows is not None:
            raw_df = raw_df.limit(max_rows)

        timings["read_setup"] = perf_counter() - start

        # Stage 3: Transformation Plan
        start = perf_counter()

        silver_df = transform_business_flags(
            raw_df,
            dtype_map=dtype_map,
        )

        timings["transform_setup"] = perf_counter() - start

        # Stage 4: Spark CSV Write Action
        start = perf_counter()

        (
            silver_df.write
            .mode("overwrite")
            .option("header", True)
            .option("quote", '"')
            .option("escape", '"')
            .csv(str(output_dir))
        )

        timings["csv_write"] = perf_counter() - start

        # Stage 5: Output Count
        start = perf_counter()

        written_df = (
            spark.read
            .option("header", True)
            .csv(str(output_dir))
        )

        total_rows = written_df.count()

        timings["output_count"] = perf_counter() - start

        print("\n=== PySpark Stage Timings ===")

        for stage, seconds in timings.items():
            print(f"{stage}: {seconds:.3f}s")

        print("\nPySpark processing completed.")
        print(f"Total rows: {total_rows:,}")
        print(f"Output columns: {len(silver_df.columns)}")

        return {
            "rows": total_rows,
            "columns": len(silver_df.columns),
            "output_dir": str(output_dir),
            "timings": timings,
        }

    finally:
        start = perf_counter()
        spark.stop()
        shutdown_seconds = perf_counter() - start

        total_seconds = perf_counter() - pipeline_start

        print(f"spark_shutdown: {shutdown_seconds:.3f}s")
        print(f"total_pipeline: {total_seconds:.3f}s")
