from __future__ import annotations

import re
from datetime import datetime
from pathlib import Path

import dagster as dg
import pandas as pd
from pandas.api.types import is_datetime64_any_dtype, is_float_dtype


DATA_DIR = Path(__file__).resolve().parents[4] / "data"
SOURCE_PATH = DATA_DIR / "transactions.csv"
OUTPUT_PATH = DATA_DIR / "clean_transactions.csv"

EXPECTED_COLUMNS = {
    "transaction_id",
    "customer_id",
    "txn_timestamp",
    "amount",
    "txn_type",
    "description",
}

def _clean_text(value: str) -> str:
    """Normalize text."""
    value = value.lower()
    value = re.sub(r"[^a-z\s]", " ", value)
    return re.sub(r"\s+", " ", value).strip()

def _read_transactions(path: Path) -> pd.DataFrame:
    return pd.read_csv(
        path,
        parse_dates=["txn_timestamp"],
    )

@dg.asset(group_name="ingestion", compute_kind="pandas")
def clean_transactions() -> Path:
    """Clean transaction descriptions and return the resulting CSV path."""
    transactions = _read_transactions(SOURCE_PATH)
    transactions["description"] = (
        transactions["description"].fillna("").astype("string").map(_clean_text)
    )

    transactions.to_csv(OUTPUT_PATH, index=False)
    return OUTPUT_PATH

def _missing_columns(transactions: pd.DataFrame) -> set[str]:
    return EXPECTED_COLUMNS.difference(transactions.columns)


@dg.asset_check(
    asset=clean_transactions,
    name="schema_types_and_non_null",
    blocking=True,
)
def schema_types_and_non_null(
    clean_transactions: Path,
) -> dg.AssetCheckResult:
    """Validate required columns, non-null values, types, and enum membership."""
    transactions = _read_transactions(clean_transactions)
    missing = _missing_columns(transactions)
    if missing:
        return dg.AssetCheckResult(
            passed=False,
            metadata={"missing_columns": sorted(missing)},
        )

    non_null = transactions[list(EXPECTED_COLUMNS)].notna().all()
    type_results = {
        "transaction_id": transactions["transaction_id"].map(
            lambda value: isinstance(value, str)
        ).all(),
        "customer_id": transactions["customer_id"].map(
            lambda value: isinstance(value, str)
        ).all(),
        "txn_timestamp": is_datetime64_any_dtype(
            transactions["txn_timestamp"].dtype
        )
        and transactions["txn_timestamp"].map(
            lambda value: isinstance(value, (datetime, pd.Timestamp))
        ).all(),
        "amount": is_float_dtype(transactions["amount"].dtype),
        "txn_type": transactions["txn_type"].isin({"debit", "credit"}).all(),
        "description": transactions["description"].map(
            lambda value: isinstance(value, str)
        ).all(),
    }

    failed_columns = sorted(
        column
        for column in EXPECTED_COLUMNS
        if not bool(non_null[column]) or not bool(type_results[column])
    )
    return dg.AssetCheckResult(
        passed=not failed_columns,
        metadata={"failed_columns": failed_columns},
    )


@dg.asset_check(
    asset=clean_transactions,
    name="amount_sign_matches_transaction_type",
    blocking=True,
)
def amount_sign_matches_transaction_type(
    clean_transactions: Path,
) -> dg.AssetCheckResult:
    """Require debits to be negative and credits to be positive."""
    transactions = _read_transactions(clean_transactions)
    missing = _missing_columns(transactions)
    if {"amount", "txn_type"}.intersection(missing):
        return dg.AssetCheckResult(
            passed=False,
            metadata={"missing_columns": sorted(missing)},
        )

    amounts = pd.to_numeric(transactions["amount"], errors="coerce")
    valid = (
        ((transactions["txn_type"] == "debit") & (amounts < 0))
        | ((transactions["txn_type"] == "credit") & (amounts > 0))
    )
    invalid_count = int((~valid).sum())
    return dg.AssetCheckResult(
        passed=invalid_count == 0,
        metadata={"invalid_row_count": invalid_count},
    )


@dg.asset_check(
    asset=clean_transactions,
    name="timestamps_are_in_the_past",
    blocking=True,
)
def timestamps_are_in_the_past(
    clean_transactions: Path,
) -> dg.AssetCheckResult:
    """Require every transaction timestamp to be earlier than the current time."""
    transactions = _read_transactions(clean_transactions)
    if "txn_timestamp" not in transactions:
        return dg.AssetCheckResult(
            passed=False, metadata={"missing_columns": ["txn_timestamp"]}
        )

    timestamps = pd.to_datetime(transactions["txn_timestamp"], errors="coerce")
    timezone = timestamps.dt.tz
    now = pd.Timestamp.now(tz=timezone)
    invalid_count = int((timestamps.isna() | (timestamps >= now)).sum())
    return dg.AssetCheckResult(
        passed=invalid_count == 0,
        metadata={"invalid_row_count": invalid_count},
    )


@dg.asset_check(
    asset=clean_transactions,
    name="transaction_ids_are_unique",
    blocking=True,
)
def transaction_ids_are_unique(
    clean_transactions: Path,
) -> dg.AssetCheckResult:
    """Require transaction IDs to be unique across the dataset."""
    transactions = _read_transactions(clean_transactions)
    if "transaction_id" not in transactions:
        return dg.AssetCheckResult(
            passed=False, metadata={"missing_columns": ["transaction_id"]}
        )

    duplicate_count = int(
        transactions["transaction_id"].duplicated(keep=False).sum()
    )
    return dg.AssetCheckResult(
        passed=duplicate_count == 0,
        metadata={"duplicate_row_count": duplicate_count},
    )
