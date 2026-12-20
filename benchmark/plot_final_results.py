from pathlib import Path

import matplotlib
matplotlib.use("Agg")

import matplotlib.pyplot as plt
import pandas as pd


RESULTS = Path("results")
IMAGES = Path("docs/images")

LIMITED_FILES = {
    100_000: "repeated_100000_20261220_041524_927559.csv",
    500_000: "repeated_500000_20261220_041724_434352.csv",
    1_000_000: "repeated_1000000_20261220_141236_218177.csv",
    2_000_000: "repeated_2000000_20261220_144606_755328.csv",
    3_354_965: "repeated_3354965_20261220_145752_479514.csv",
}

NO_LIMIT_FILE = (
    "repeated_3354965_nolimit_"
    "20261220_152923_651397.csv"
)

COLORS = {
    "pandas": "#2563EB",
    "pyspark": "#F97316",
}


def load_results():
    records = []

    experiments = [
        (rows, filename, "limited")
        for rows, filename in LIMITED_FILES.items()
    ]
    experiments.append(
        (3_354_965, NO_LIMIT_FILE, "no-limit")
    )

    for rows, filename, mode in experiments:
        df = pd.read_csv(RESULTS / filename)

        for engine in ("pandas", "pyspark"):
            values = df.loc[
                (df["engine"] == engine)
                & (df["rows"] == rows),
                "elapsed_seconds",
            ]

            if len(values) != 3:
                raise ValueError(
                    f"Expected 3 runs: {rows}, {engine}, {mode}"
                )

            median = values.median()

            records.append({
                "rows": rows,
                "engine": engine,
                "mode": mode,
                "median_seconds": median,
                "throughput": rows / median,
            })

    return pd.DataFrame(records)


def draw_chart(summary, metric, ylabel, title, filename):
    fig, ax = plt.subplots(figsize=(11, 6.5))

    for engine in ("pandas", "pyspark"):
        color = COLORS[engine]

        limited = summary[
            (summary["engine"] == engine)
            & (summary["mode"] == "limited")
        ].sort_values("rows")

        ax.plot(
            limited["rows"] / 1_000_000,
            limited[metric],
            marker="o",
            linewidth=2.5,
            markersize=7,
            color=color,
            label=f"{engine.title()} · Limited",
        )

        full = summary[
            (summary["engine"] == engine)
            & (summary["mode"] == "no-limit")
        ].iloc[0]

        # No-Limit: display value labels without diamond markers.
        value = limited.iloc[-1][metric]
        label = (
            f"{value:.1f}s"
            if metric == "median_seconds"
            else f"{value / 1000:.1f}K"
        )

        # Place all labels beside the last data point.
        offset = (8, 0)

        ax.annotate(
            label,
            (limited.iloc[-1]["rows"] / 1_000_000, value),
            xytext=offset,
            textcoords="offset points",
            ha="left",
            va="center",
            fontsize=11,
            fontweight="bold",
            color=color,
        )

    ax.set_title(title, fontsize=17, fontweight="bold", pad=16)
    ax.set_xlabel("Dataset Size (Million Records)")
    ax.set_ylabel(ylabel)
    ax.set_xticks([0.1, 0.5, 1, 2, 3.354965])
    ax.set_xticklabels(["100K", "500K", "1M", "2M", "3.35M"])
    ax.set_xlim(0, 3.9)
    ax.set_ylim(
        0,
        summary[metric].max() * 1.15,
    )
    ax.grid(alpha=0.2)
    ax.legend(frameon=False, fontsize=9, loc="upper left")

    fig.text(
        0.5,
        0.015,
        "WSL2 | Spark local[4] | End-to-End | "
        "Median of 3 runs | Full Dataset includes No-Limit result",
        ha="center",
        fontsize=9,
        color="#64748B",
    )

    fig.tight_layout(rect=[0, 0.045, 1, 1])

    output = IMAGES / filename
    fig.savefig(output, dpi=200, bbox_inches="tight")
    plt.close(fig)

    print(f"Saved: {output}")


def main():
    IMAGES.mkdir(parents=True, exist_ok=True)

    summary = load_results()

    print("=== Final Benchmark Summary ===")
    print(summary.to_string(index=False))

    draw_chart(
        summary,
        metric="median_seconds",
        ylabel="Median Execution Time (seconds)",
        title="Pandas vs PySpark | Scaling Performance",
        filename="scaling-performance.png",
    )

    draw_chart(
        summary,
        metric="throughput",
        ylabel="Throughput (records/second)",
        title="Pandas vs PySpark | Throughput Comparison",
        filename="throughput-comparison.png",
    )

    print("\nStatus: PASS")


if __name__ == "__main__":
    main()
