# Pandas vs PySpark — ETL Performance Benchmark

An end-to-end ETL benchmarking project comparing Pandas and PySpark using a real-world-style vendor payments dataset.

The project focuses on data transformation correctness, execution time, throughput, scalability, and Spark execution behavior.

## Project Overview

| Item | Details |
|---|---|
| Dataset | Vendor Payments CSV |
| Input Records | 3,354,965 |
| Input Columns | 33 |
| Output Columns | 49 |
| Engines | Pandas 2.3.3 / PySpark 4.3.0 |
| Runtime | Python 3.12 / Ubuntu WSL2 |
| Spark Mode | Local mode (`local[4]`) |
| Benchmark Repetitions | 3 per engine |
| Output Format | CSV |

The same business transformation logic is implemented with two different processing engines.

### ETL Workflow

```text
                 Vendor Payments CSV
                         |
              +----------+----------+
              |                     |
        Pandas Pipeline       PySpark Pipeline
              |                     |
        Chunk Processing      Spark DataFrame
        100K rows/chunk       Local Parallelism
              |                     |
         Data Cleaning         Data Cleaning
         Type Handling         Type Handling
         Business Flags        Business Flags
              |                     |
         Silver CSV           Partitioned CSV
              |                     |
              +----------+----------+
                         |
               Correctness Validation
                         |
                Performance Analysis
```

## Technology Stack

- Python, Pandas, PySpark
- Apache Spark, Java
- Matplotlib
- Ubuntu on WSL2
- CSV and SHA-256
- Git and GitHub

## Benchmark Methodology

The benchmark measures wall-clock execution time for each ETL pipeline, including process startup, reading, transformation, CSV writing, and validation-related operations performed by the runner.

Each engine runs in a fresh Python subprocess.

Execution order alternates between engines:

```text
Round 1: Pandas  -> PySpark
Round 2: PySpark -> Pandas
Round 3: Pandas  -> PySpark
```

The median of three runs is used for comparison.

Dataset sizes:

- 100,000 rows
- 500,000 rows
- 1,000,000 rows
- 2,000,000 rows
- 3,354,965 rows

The primary scaling experiment uses row-limited workloads. A separate full-dataset experiment removes the row limit.

## Scaling Performance

![Pandas vs PySpark Scaling Performance](docs/images/scaling-performance.png)

### Limited Benchmark Results

| Records | Pandas Median | PySpark Median | Faster Engine |
|---|---:|---:|---|
| 100K | 8.541 s | 21.493 s | Pandas |
| 500K | 40.558 s | 46.062 s | Pandas |
| 1M | 84.385 s | 51.636 s | PySpark |
| 2M | 164.001 s | 57.062 s | PySpark |
| 3.35M | 267.542 s | 62.025 s | PySpark |

**Note:** The plotted lines represent limited workloads, including a Spark `limit()` operation. The no-limit experiment is reported separately below.

## Throughput Comparison

![Pandas vs PySpark Throughput Comparison](docs/images/throughput-comparison.png)

Throughput is calculated as:

```text
Throughput = Number of Records / Elapsed Seconds
```

The graph displays median-based throughput for the limited benchmark.

## Full Dataset — No-Limit Experiment

Both engines processed the complete 3,354,965-row CSV without a row limit.

| Metric | Pandas | PySpark |
|---|---:|---:|
| Median Execution Time | 269.062 s | 49.097 s |
| Throughput | 12,469 rows/s | 68,333 rows/s |
| Records Processed | 3,354,965 | 3,354,965 |

**Observed speedup: approximately 5.48x for PySpark** in this specific environment and workload.

This result does not imply that PySpark is universally faster than Pandas.

## Data Correctness Validation

The output datasets were validated after processing the full dataset.

| Validation Metric | Result |
|---|---|
| Pandas Output Rows | 3,354,965 |
| PySpark Output Rows | 3,354,965 |
| Output Columns | 49 |
| Normalized Record Hash Mismatches | 0 |
| Validation Status | PASS |

Validation approach:

1. Read Pandas and PySpark CSV outputs without loading the complete datasets into memory.
2. Compare the expected 49-column schema.
3. Normalize known equivalent representations of timestamps, Booleans, and numeric values.
4. Preserve business identifiers, including leading zeros.
5. Generate SHA-256 hashes from the normalized values of all columns.
6. Sort and compare record hashes independently of row order, preserving duplicate counts.

The results establish equivalence under the defined normalization contract, rather than byte-for-byte equality of the CSV files.

## Spark Execution Plan Findings

Spark was configured with `local[4]`, and the input CSV was divided into 10 input partitions during inspection.

The physical plans showed:

- CSV FileScan operations
- Project operators for transformation expressions
- A CollectLimit operator when `limit()` was used
- No Exchange operator in the inspected transformation plans

Removing the row limit improved the observed full-dataset PySpark median from 62.025 seconds to 49.097 seconds.

The benchmark does not establish that CollectLimit alone caused the entire difference. Additional Spark task metrics would be needed for a definitive explanation.

## Running the Project

Create a Python virtual environment and install the project dependencies.

The benchmark commands below assume that the input dataset is available at:

```text
data/raw/vendor_payments.csv
```

Run a repeated limited benchmark:

```bash
python -m benchmark.repeated_benchmark --rows 100000 --repeats 3
```

Run the full-dataset no-limit benchmark:

```bash
python -m benchmark.repeated_benchmark --rows 3354965 --repeats 3 --no-limit
```

Regenerate the visualization figures from recorded results:

```bash
python -m benchmark.plot_final_results
```

Validate the full dataset output using the recorded no-limit Round 1 files:

```bash
python -m tests.validate_full_outputs
```

The last command expects the existing output paths configured in the validator.

## Limitations

- Spark was tested in local mode, not on a distributed cluster.
- Startup and output validation overhead are included in wall-clock measurements.
- The scaling benchmark uses limited workloads, while the no-limit benchmark is a separate experiment.
- Results depend on hardware, data characteristics, transformation logic, I/O, caching, and runtime configuration.
- Three repetitions provide preliminary repeatability evidence, not a comprehensive statistical performance study.
- The original dataset and generated processing outputs are excluded from Git.

## Future Improvements

- Memory and CPU profiling
- Spark worker-thread configuration experiments
- Partition tuning
- Transformation-only benchmarks
- CSV vs Parquet comparison
- Spark UI task-level analysis
