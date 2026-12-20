from pathlib import Path

import numpy as np
from sklearn.metrics import (
    accuracy_score,
    average_precision_score,
    balanced_accuracy_score,
    f1_score,
    log_loss,
    roc_auc_score,
)

ROOT = Path(__file__).parent
DATA = ROOT / "data"
MODELS = ROOT / "models"
RESULTS = ROOT / "results"

SEED = 42
LABEL = "label"

TRAIN = {name: DATA / f"train_{name}.parquet" for name in ("100k", "1m", "full", "full_x5")}
TEST = DATA / "test.parquet"

RAW_FEATURES = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "fare_amount",
    "extra",
    "tolls_amount",
    "Airport_fee",
    "VendorID",
    "RatecodeID",
    "PULocationID",
    "DOLocationID",
]
NUMERIC = [
    "passenger_count",
    "log_distance",
    "log_fare",
    "duration_min",
    "speed_mph",
    "extra",
    "tolls_amount",
    "Airport_fee",
    "is_weekend",
]
CATEGORICAL = ["hour", "weekday", "VendorID", "RatecodeID", "PULocationID", "DOLocationID"]

REG_PARAM = 0.01
MAX_ITER = 100


def metrics(y: np.ndarray, p: np.ndarray) -> dict[str, float]:
    pred = p >= 0.5
    return {
        "roc_auc": float(roc_auc_score(y, p)),
        "pr_auc": float(average_precision_score(y, p)),
        "pr_auc_no_tip": float(average_precision_score(1 - y, 1 - p)),
        "log_loss": float(log_loss(y, p)),
        "f1": float(f1_score(y, pred)),
        "accuracy": float(accuracy_score(y, pred)),
        "balanced_accuracy": float(balanced_accuracy_score(y, pred)),
    }
