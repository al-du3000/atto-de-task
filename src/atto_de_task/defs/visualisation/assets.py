import base64
import io
import os
import tempfile
from pathlib import Path

os.environ.setdefault(
    "MPLCONFIGDIR",
    str(Path(tempfile.gettempdir()) / "matplotlib"),
)

import dagster as dg
import matplotlib
import pandas as pd


matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.figure import Figure


DATA_DIR = Path(__file__).resolve().parents[4] / "data"


def _customer_value_chart(
    aggregates: pd.DataFrame,
    value_column: str,
    title: str,
    x_label: str,
) -> Figure:
    figure, axis = plt.subplots(figsize=(10, 6))
    bars = axis.barh(aggregates["customer_id"], aggregates[value_column])
    axis.bar_label(
        bars,
        labels=[f"{value:,.2f}" for value in aggregates[value_column]],
        padding=3,
    )
    axis.set_title(title)
    axis.set_xlabel(x_label)
    axis.set_ylabel("Customer ID")
    axis.grid(axis="x", alpha=0.25)
    axis.margins(x=0.15)
    figure.tight_layout()
    return figure


def _histogram(
    values: pd.Series,
    title: str,
    x_label: str,
) -> Figure:
    figure, axis = plt.subplots(figsize=(10, 6))
    axis.hist(values.dropna(), bins="auto", edgecolor="black")
    axis.set_title(title)
    axis.set_xlabel(x_label)
    axis.set_ylabel("Number of Customers")
    figure.tight_layout()
    return figure


def _chart_metadata(
    figure: Figure,
    alt_text: str,
    output_path: Path,
    key_prefix: str,
) -> dict[str, dg.MetadataValue]:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    figure.savefig(output_path, format="png")

    buffer = io.BytesIO()
    figure.savefig(buffer, format="png")
    plt.close(figure)
    image_data = base64.b64encode(buffer.getvalue()).decode("utf-8")
    return {
        f"{key_prefix}_chart": dg.MetadataValue.md(
            f"![{alt_text}](data:image/png;base64,{image_data})"
        ),
        f"{key_prefix}_png_file": dg.MetadataValue.path(output_path),
    }


@dg.asset(group_name="visualisation", compute_kind="matplotlib")
def avg_amount_distribution(customer_aggregates: Path) -> dg.MaterializeResult:
    """Plot exact customer averages and their histogram."""
    aggregates = pd.read_csv(customer_aggregates)
    customer_figure = _customer_value_chart(
        aggregates,
        value_column="avg_amount",
        title="Average Transaction Amount per Customer",
        x_label="Average Transaction Amount",
    )
    histogram_figure = _histogram(
        aggregates["avg_amount"],
        title="Distribution of Average Transaction Amount",
        x_label="Average Transaction Amount",
    )

    return dg.MaterializeResult(
        metadata={
            **_chart_metadata(
                customer_figure,
                "Average transaction amount per customer",
                DATA_DIR / "avg_amount_distribution.png",
                key_prefix="customer",
            ),
            **_chart_metadata(
                histogram_figure,
                "Average amount histogram",
                DATA_DIR / "avg_amount_histogram.png",
                key_prefix="histogram",
            ),
        }
    )


@dg.asset(group_name="visualisation", compute_kind="matplotlib")
def balance_distribution(customer_aggregates: Path) -> dg.MaterializeResult:
    """Plot exact customer balances and their histogram."""
    aggregates = pd.read_csv(customer_aggregates)
    customer_figure = _customer_value_chart(
        aggregates,
        value_column="balance",
        title="Balance per Customer",
        x_label="Balance",
    )
    histogram_figure = _histogram(
        aggregates["balance"],
        title="Distribution of Customer Balance",
        x_label="Balance",
    )

    return dg.MaterializeResult(
        metadata={
            **_chart_metadata(
                customer_figure,
                "Balance per customer",
                DATA_DIR / "balance_distribution.png",
                key_prefix="customer",
            ),
            **_chart_metadata(
                histogram_figure,
                "Customer balance histogram",
                DATA_DIR / "balance_histogram.png",
                key_prefix="histogram",
            ),
        }
    )
