import numpy as np
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline, make_pipeline
from sklearn.preprocessing import FunctionTransformer, OneHotEncoder, StandardScaler

from common import CATEGORICAL, MAX_ITER, NUMERIC, REG_PARAM


def derive(df: pd.DataFrame) -> pd.DataFrame:
    pickup = df.tpep_pickup_datetime.dt
    minutes = (df.tpep_dropoff_datetime - df.tpep_pickup_datetime).dt.total_seconds() / 60
    return df.assign(
        log_distance=np.log1p(df.trip_distance),
        log_fare=np.log1p(df.fare_amount),
        duration_min=minutes,
        speed_mph=df.trip_distance / (minutes / 60),
        hour=pickup.hour,
        weekday=pickup.weekday,
        is_weekend=(pickup.weekday >= 5).astype("float64"),
    )


def feature_steps() -> list:
    encode = ColumnTransformer(
        [
            ("numeric", make_pipeline(SimpleImputer(strategy="median"), StandardScaler()), NUMERIC),
            ("categorical", OneHotEncoder(handle_unknown="ignore"), CATEGORICAL),
        ],
        sparse_threshold=1.0,
    )
    scale = StandardScaler(with_mean=False)
    return [("derive", FunctionTransformer(derive)), ("encode", encode), ("scale", scale)]


def build_pipeline(n_rows: int) -> Pipeline:
    model = LogisticRegression(alpha=n_rows * REG_PARAM, solver="lbfgs", max_iter=MAX_ITER)
    return Pipeline([*feature_steps(), ("model", model)])
