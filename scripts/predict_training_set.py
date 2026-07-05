#!/usr/bin/env python3

import csv
import json
from pathlib import Path
from urllib.request import Request, urlopen


PROJECT_ROOT = Path(__file__).resolve().parents[1]
TRAINING_SET = PROJECT_ROOT / "artifacts" / "training_set.csv"
PREDICT_URL = "http://127.0.0.1:8000/predict"

FLOAT_FEATURES = (
    "txn_count",
    "total_debit",
    "total_credit",
    "avg_amount",
)
INTEGER_FEATURES = (
    "kw_rent",
    "kw_netflix",
    "kw_tesco",
    "kw_salary",
    "kw_bonus",
)


def _payload_from_row(row: dict[str, str]) -> dict[str, float | int]:
    payload: dict[str, float | int] = {
        feature: float(row[feature]) for feature in FLOAT_FEATURES
    }
    payload.update({feature: int(row[feature]) for feature in INTEGER_FEATURES})
    return payload


def _predict(payload: dict[str, float | int]) -> dict[str, object]:
    request = Request(
        PREDICT_URL,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urlopen(request, timeout=10) as response:
        return json.load(response)


def main() -> None:
    with TRAINING_SET.open(newline="", encoding="utf-8") as csv_file:
        for row in csv.DictReader(csv_file):
            customer_id = row["customer_id"]
            result = _predict(_payload_from_row(row))
            print(json.dumps({"customer_id": customer_id, **result}))


if __name__ == "__main__":
    main()
