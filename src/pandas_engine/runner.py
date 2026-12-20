from pathlib import Path

import pandas as pd

from src.pandas_engine.transform import transform_chunk


def run_pandas_pipeline(
    input_file: Path,
    output_file: Path,
    chunk_size: int = 100_000,
    max_rows: int | None = None,
) -> dict:
    """
    Run Pandas chunk processing independently
    from the original production pipeline.
    """

    if not input_file.exists():
        raise FileNotFoundError(f"Input file not found: {input_file}")

    if chunk_size <= 0:
        raise ValueError("chunk_size must be greater than zero")

    if max_rows is not None and max_rows <= 0:
        raise ValueError("max_rows must be greater than zero")

    output_file.parent.mkdir(parents=True, exist_ok=True)

    total_rows = 0
    total_chunks = 0

    reader = pd.read_csv(
        input_file,
        chunksize=chunk_size,
        encoding="utf-8-sig",
        low_memory=False,
        nrows=max_rows,
        dtype={
            "Purchase Order": object,
            "Fund Category Code": object,
        },
    )

    with output_file.open("w", encoding="utf-8", newline="") as output:
        for chunk in reader:
            silver_chunk = transform_chunk(chunk)

            silver_chunk.to_csv(
                output,
                index=False,
                header=(total_chunks == 0),
            )

            total_rows += len(silver_chunk)
            total_chunks += 1

            print(
                f"Processed chunk {total_chunks}: "
                f"{len(silver_chunk):,} rows"
            )

    print("Pandas processing completed.")
    print(f"Total rows: {total_rows:,}")
    print(f"Total chunks: {total_chunks}")

    return {
        "rows": total_rows,
        "chunks": total_chunks,
        "output_file": str(output_file),
    }


if __name__ == "__main__":
    run_pandas_pipeline(
        input_file=Path("data/raw/vendor_payments.csv"),
        output_file=Path("data/output/pandas/silver.csv"),
        chunk_size=100_000,
        max_rows=100,
    )
