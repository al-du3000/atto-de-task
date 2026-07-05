import re
from pathlib import Path

import dagster as dg
import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[4]
LABELS_PATH = PROJECT_ROOT / "data" / "labels.csv"
OUTPUT_PATH = PROJECT_ROOT / "artifacts" / "training_set.csv"
KEYWORD_FEATURES = {
    "kw_rent": ("rent",),
    "kw_netflix": ("netflix", "disney+", "hulu", "prime video"),
    "kw_tesco": ("tesco", "asda", "sainsburys"),
    "kw_salary": ("payroll", "salary", "income"),
    "kw_bonus": ("bonus",),
}


def _keyword_pattern(keywords: tuple[str, ...]) -> str:
    normalized_keywords = (
        re.sub(r"\s+", " ", re.sub(r"[^a-z\s]", " ", keyword.lower())).strip()
        for keyword in keywords
    )
    alternatives = "|".join(re.escape(keyword) for keyword in normalized_keywords)
    return rf"(?<!\w)(?:{alternatives})(?!\w)"


@dg.asset(group_name="transformation", compute_kind="pandas")
def customer_aggregates(clean_transactions: Path) -> Path:
    """Create customer-level transaction features and merge their labels."""
    transactions = pd.read_csv(clean_transactions)
    labels = pd.read_csv(LABELS_PATH)

    aggregates = (
        transactions.groupby("customer_id")
        .agg(
            txn_count=("transaction_id", "count"),
            total_debit=("amount", lambda amounts: amounts[amounts < 0].sum()),
            total_credit=("amount", lambda amounts: amounts[amounts > 0].sum()),
            avg_amount=("amount", "mean"),
            balance=("amount", "sum"),
            min_debit=("amount", lambda amounts: amounts[amounts < 0].max()),
            avg_debit=("amount", lambda amounts: amounts[amounts < 0].mean()),
            max_credit=("amount", lambda amounts: amounts[amounts > 0].max()),
            all_desc=("description", lambda descriptions: " ".join(descriptions)),
            recurring_rent=(
                "description",
                lambda descriptions: descriptions.str.contains(
                    r"\brent\b", regex=True
                ).sum()
                > 1,
            ),
        )
        .reset_index()
    )
    aggregates[["min_debit", "max_credit"]] = aggregates[
        ["min_debit", "max_credit"]
    ].fillna(0.0)

    for feature_name, keywords in KEYWORD_FEATURES.items():
        aggregates[feature_name] = (
            aggregates["all_desc"]
            .str.contains(_keyword_pattern(keywords), regex=True)
            .astype(int)
        )

    training_set = aggregates.merge(labels, on="customer_id", how="left")
    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    training_set.to_csv(OUTPUT_PATH, index=False)
    return OUTPUT_PATH
