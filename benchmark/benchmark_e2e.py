import argparse
from pathlib import Path
from time import perf_counter

from src.pandas_engine.runner import run_pandas_pipeline
from src.pyspark_engine.runner import run_pyspark_pipeline


INPUT_FILE = Path("data/raw/vendor_payments.csv")
CHUNK_SIZE = 100_000


def get_output_size(path: Path) -> int:
    if path.is_file():
        return path.stat().st_size

    if path.is_dir():
        return sum(
            file.stat().st_size
            for file in path.rglob("*.csv")
        )

    raise FileNotFoundError(path)


def benchmark_engine(name, runner, output_path):
    print(f"\n=== {name} Benchmark ===")

    start = perf_counter()
    result = runner()
    elapsed = perf_counter() - start

    validation_time = result.get("timings", {}).get(
        "output_count", 0.0
    )
    processing_time = elapsed - validation_time

    rows = result["rows"]
    throughput = rows / processing_time
    output_mib = get_output_size(output_path) / (1024 ** 2)

    print(f"Rows: {rows:,}")
    print(f"Elapsed: {elapsed:.3f} seconds")
    print(f"Processing Time: {processing_time:.3f} seconds")
    print(f"Validation Time: {validation_time:.3f} seconds")
    print(f"Throughput: {throughput:,.2f} rows/sec")
    print(f"Output Size: {output_mib:.2f} MiB")

    return {
        "engine": name,
        "rows": rows,
        "elapsed_seconds": elapsed,
        "processing_seconds": processing_time,
        "validation_seconds": validation_time,
        "rows_per_second": throughput,
        "output_mib": output_mib,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--rows",
        type=int,
        default=100_000,
        help="Number of records to benchmark",
    )

    args = parser.parse_args()

    if args.rows <= 0:
        parser.error("--rows must be greater than zero")

    max_rows = args.rows
    label = f"{max_rows // 1000}k"

    pandas_output = Path(
        f"data/output/pandas/benchmark_{label}.csv"
    )

    spark_output = Path(
        f"data/output/pyspark/benchmark_{label}"
    )

    print(f"\n=== Scaling Benchmark: {max_rows:,} Rows ===")

    pandas_result = benchmark_engine(
        name="Pandas",
        runner=lambda: run_pandas_pipeline(
            input_file=INPUT_FILE,
            output_file=pandas_output,
            chunk_size=CHUNK_SIZE,
            max_rows=max_rows,
        ),
        output_path=pandas_output,
    )

    spark_result = benchmark_engine(
        name="PySpark",
        runner=lambda: run_pyspark_pipeline(
            input_file=INPUT_FILE,
            output_dir=spark_output,
            max_rows=max_rows,
        ),
        output_path=spark_output,
    )

    print("\n=== Benchmark Summary ===")

    for result in [pandas_result, spark_result]:
        print(
            f"{result['engine']}: "
            f"{result['elapsed_seconds']:.3f}s, "
            f"{result['rows_per_second']:,.2f} rows/sec"
        )


if __name__ == "__main__":
    main()
