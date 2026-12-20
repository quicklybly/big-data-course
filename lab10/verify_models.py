"""Загружает сохранённые модели в новом процессе и сверяет предсказания с полученными при обучении."""

import joblib
import numpy as np
import pandas as pd
from pyspark.ml import PipelineModel

import spark_pipeline
from common import DATA, MODELS, TEST


def check(name: str, p: np.ndarray) -> np.ndarray:
    diff = np.abs(p - np.load(DATA / f"predictions_{name}.npy")).max()
    if diff > 1e-9:
        raise SystemExit(f"{name}: predictions differ after reload, max |diff| = {diff}")
    print(f"{name}: OK, строк {len(p):,}, max |diff| = {diff:.1e}")
    return p


p_sklearn = check(
    "sklearn", joblib.load(MODELS / "sklearn.joblib").predict_proba(pd.read_parquet(TEST))[:, 1]
)
spark = spark_pipeline.create_session(cores=18)
p_spark = check(
    "spark",
    spark_pipeline.predict(
        PipelineModel.load(str(MODELS / "spark")), spark.read.parquet(str(TEST))
    ),
)
spark.stop()
diff = np.abs(p_spark - p_sklearn)
print(f"spark vs sklearn: средняя |разница| P = {diff.mean():.1e}, макс. = {diff.max():.1e}")
