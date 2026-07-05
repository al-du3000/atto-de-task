import dagster as dg
from atto_de_task.defs.ingestion.assets import (
    clean_transactions,
)

customer_txn_features_job = dg.define_asset_job(
    selection=dg.AssetSelection.assets(clean_transactions).downstream(),
    name = "customer_txn_features_job",
)
