import argparse
from datetime import datetime
import csv
import statistics
import subprocess
import sys
from pathlib import Path
from time import perf_counter


RESULTS_DIR = Path("results")
OUTPUT_DIR = Path("data/output")
INPUT_FILE = Path("data/raw/vendor_payments.csv")


def run_engine(
    engine: str,
    rows: int,
    round_no: int,
    run_id: str,
    no_limit: bool = False,
):
    max_rows = None if no_limit else rows

    if engine == "pandas":
        output = OUTPUT_DIR / "repeated" / run_id / "pandas" / (
            f"round_{round_no}.csv"
        )
        code = (
            "from pathlib import Path; "
            "from src.pandas_engine.runner import run_pandas_pipeline; "
            f"run_pandas_pipeline(Path({str(INPUT_FILE)!r}), "
            f"Path({str(output)!r}), "
            f"chunk_size=100000, max_rows={max_rows!r})"
        )
    else:
        output = OUTPUT_DIR / "repeated" / run_id / "pyspark" / (
            f"round_{round_no}"
        )
        code = (
            "from pathlib import Path; "
            "from src.pyspark_engine.runner import run_pyspark_pipeline; "
            f"run_pyspark_pipeline(Path({str(INPUT_FILE)!r}), "
            f"Path({str(output)!r}), max_rows={max_rows!r})"
        )

    print(f"\nRunning {engine}, round {round_no}, rows={rows:,}", flush=True)

    start = perf_counter()

    subprocess.run(
        [sys.executable, "-c", code],
        check=True,
    )

    elapsed = perf_counter() - start

    return {
        "rows": rows,
        "round": round_no,
        "engine": engine,
        "elapsed_seconds": round(elapsed, 3),
        "rows_per_second": round(rows / elapsed, 2),
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=100_000)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--no-limit", action="store_true")
    args = parser.parse_args()

    if args.rows <= 0 or args.repeats <= 0:
        parser.error("--rows and --repeats must be positive")

    if args.no_limit and args.rows != 3_354_965:
        parser.error(
            "--no-limit requires --rows 3354965 "
            "for the current full dataset"
        )

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)

    results = []

    timestamp = datetime.now().strftime(
        "%Y%m%d_%H%M%S_%f"
    )

    mode = "nolimit" if args.no_limit else "limited"
    run_id = f"{args.rows}_{mode}_{timestamp}"

    output_file = RESULTS_DIR / (
        f"repeated_{run_id}.csv"
    )

    fieldnames = [
        "rows",
        "round",
        "engine",
        "elapsed_seconds",
        "rows_per_second",
    ]

    with output_file.open(
        "w",
        newline="",
        encoding="utf-8",
    ) as f:
        writer = csv.DictWriter(
            f,
            fieldnames=fieldnames,
        )
        writer.writeheader()
        f.flush()

        for round_no in range(1, args.repeats + 1):
            if round_no % 2 == 1:
                order = ["pandas", "pyspark"]
            else:
                order = ["pyspark", "pandas"]

            for engine in order:
                result = run_engine(
                    engine, args.rows, round_no, run_id,
                    no_limit=args.no_limit,
                )
                results.append(result)
                writer.writerow(result)
                f.flush()

    print("\n=== Repeated Benchmark Summary ===")

    for engine in ["pandas", "pyspark"]:
        times = [
            item["elapsed_seconds"]
            for item in results
            if item["engine"] == engine
        ]

        print(
            f"{engine}: "
            f"median={statistics.median(times):.3f}s, "
            f"min={min(times):.3f}s, "
            f"max={max(times):.3f}s"
        )

    print(f"\nResults saved: {output_file}")


if __name__ == "__main__":
    main()
