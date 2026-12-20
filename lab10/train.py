import json
import sys

import joblib
import numpy as np
import pandas as pd
from sklearn.metrics import log_loss

from common import DATA, LABEL, MODELS, REG_PARAM, RESULTS, TEST, TRAIN, metrics


def train_spark() -> tuple[np.ndarray, dict]:
    from pyspark.ml.evaluation import BinaryClassificationEvaluator

    import spark_pipeline

    spark = spark_pipeline.create_session(cores=18)
    train = spark.read.parquet(str(TRAIN["full"])).cache()
    model = spark_pipeline.build_pipeline().fit(train)
    test = spark.read.parquet(str(TEST))
    evaluator = BinaryClassificationEvaluator(labelCol=LABEL, metricName="areaUnderROC")
    p = spark_pipeline.predict(model, test)
    lr = model.stages[-1]
    info = {
        "iterations": lr.summary.totalIterations,
        "train_objective": lr.summary.objectiveHistory[-1],
        "n_features": lr.numFeatures,
        "spark_evaluator_roc_auc": evaluator.evaluate(model.transform(test)),
    }
    model.write().overwrite().save(str(MODELS / "spark"))
    spark.stop()
    return p, info


def train_sklearn() -> tuple[np.ndarray, dict]:
    import sklearn_pipeline

    train = pd.read_parquet(TRAIN["full"])
    model = sklearn_pipeline.build_pipeline(len(train)).fit(train, train[LABEL])
    lr = model.named_steps["model"]
    p_train = model.predict_proba(train)[:, 1]
    info = {
        "iterations": int(lr.n_iter_[0]),
        "train_objective": float(
            log_loss(train[LABEL], p_train) + REG_PARAM / 2 * (lr.coef_**2).sum()
        ),
        "n_features": lr.coef_.shape[1],
    }
    joblib.dump(model, MODELS / "sklearn.joblib")
    return model.predict_proba(pd.read_parquet(TEST))[:, 1], info


def main() -> None:
    engine = sys.argv[1]
    MODELS.mkdir(exist_ok=True)
    RESULTS.mkdir(exist_ok=True)
    p, info = {"spark": train_spark, "sklearn": train_sklearn}[engine]()
    y = pd.read_parquet(TEST, columns=[LABEL])[LABEL].to_numpy()
    np.save(DATA / f"predictions_{engine}.npy", p)
    prior = pd.read_parquet(TRAIN["full"], columns=[LABEL])[LABEL].mean()
    result = {**info, **metrics(y, p), "baseline": metrics(y, np.full(len(y), prior))}
    (RESULTS / f"quality_{engine}.json").write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
