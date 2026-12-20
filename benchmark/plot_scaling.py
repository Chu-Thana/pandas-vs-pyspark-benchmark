from pathlib import Path

import matplotlib
matplotlib.use("Agg")

import matplotlib.pyplot as plt
import pandas as pd


RESULTS_DIR = Path("results")
IMAGES_DIR = Path("docs/images")

RESULT_FILES = {
    100_000: "repeated_100000_20261220_041524_927559.csv",
    500_000: "repeated_500000_20261220_041724_434352.csv",
    1_000_000: "repeated_1000000_20261220_141236_218177.csv",
}


def main():
    IMAGES_DIR.mkdir(parents=True, exist_ok=True)

    records = []

    for rows, filename in RESULT_FILES.items():
        df = pd.read_csv(RESULTS_DIR / filename)

        for engine in ("pandas", "pyspark"):
            values = df.loc[
                df["engine"] == engine,
                "elapsed_seconds",
            ]

            if len(values) != 3:
                raise ValueError(
                    f"Expected 3 runs: {rows} / {engine}"
                )

            records.append({
                "rows": rows,
                "engine": engine,
                "median_seconds": values.median(),
            })

    summary = pd.DataFrame(records)

    fig, ax = plt.subplots(figsize=(10, 6))

    colors = {
        "pandas": "#2563EB",
        "pyspark": "#F97316",
    }

    labels = {
        "pandas": "Pandas",
        "pyspark": "PySpark",
    }

    for engine in ("pandas", "pyspark"):
        subset = summary[
            summary["engine"] == engine
        ].sort_values("rows")

        x = subset["rows"] / 1000
        y = subset["median_seconds"]

        ax.plot(
            x,
            y,
            marker="o",
            linewidth=2.8,
            markersize=9,
            color=colors[engine],
            label=labels[engine],
        )

        for xi, yi in zip(x, y):
            ax.annotate(
                f"{yi:.1f}s",
                (xi, yi),
                xytext=(0, 11),
                textcoords="offset points",
                ha="center",
                fontsize=10,
            )

    ax.set_title(
        "Pandas vs PySpark | Scaling Performance",
        fontsize=17,
        fontweight="bold",
        pad=20,
    )

    ax.set_xlabel("Dataset Size (Thousands of Records)")
    ax.set_ylabel("Median Execution Time (Seconds)")

    ax.set_xticks([100, 500, 1000])
    ax.set_xticklabels(["100K", "500K", "1M"])

    ax.grid(alpha=0.2)
    ax.legend(frameon=False)

    fig.text(
        0.5,
        0.02,
        "WSL2 | PySpark local[4] | End-to-End | "
        "3 runs per engine | Lower is better",
        ha="center",
        fontsize=9,
        color="#64748B",
    )

    fig.tight_layout(rect=[0, 0.05, 1, 1])

    output = IMAGES_DIR / "scaling-performance.png"

    fig.savefig(
        output,
        dpi=200,
        bbox_inches="tight",
    )

    plt.close(fig)

    print("=== Scaling Visualization ===")
    print(summary.to_string(index=False))
    print(f"\nSaved: {output}")
    print("Status: PASS")


if __name__ == "__main__":
    main()
