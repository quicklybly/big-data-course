import numpy as np
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import (
    Imputer,
    OneHotEncoder,
    SQLTransformer,
    StandardScaler,
    StringIndexer,
    VectorAssembler,
)
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession

from common import CATEGORICAL, LABEL, MAX_ITER, NUMERIC, REG_PARAM

MINUTES = (
    "((unix_micros(CAST(tpep_dropoff_datetime AS TIMESTAMP))"
    " - unix_micros(CAST(tpep_pickup_datetime AS TIMESTAMP))) / 6e7D)"
)


def create_session(cores: int) -> SparkSession:
    return (
        SparkSession.builder.master(f"local[{cores}]")
        .appName("lab10")
        .config("spark.driver.memory", "16g")
        .config("spark.sql.shuffle.partitions", cores)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.log.level", "ERROR")
        .getOrCreate()
    )


def feature_stages() -> list:
    derive = SQLTransformer(
        statement=f"""
        SELECT *,
               log1p(trip_distance)                              AS log_distance,
               log1p(fare_amount)                                AS log_fare,
               {MINUTES}                                         AS duration_min,
               trip_distance / ({MINUTES} / 60)                  AS speed_mph,
               hour(tpep_pickup_datetime)                        AS hour,
               weekday(tpep_pickup_datetime)                     AS weekday,
               CAST(weekday(tpep_pickup_datetime) >= 5 AS DOUBLE) AS is_weekend
        FROM __THIS__
        """
    )
    imputer = Imputer(
        inputCols=["passenger_count"], outputCols=["passenger_count_imputed"], strategy="median"
    )
    numeric = [c if c != "passenger_count" else "passenger_count_imputed" for c in NUMERIC]
    numeric_vector = VectorAssembler(inputCols=numeric, outputCol="numeric")
    scaler = StandardScaler(inputCol="numeric", outputCol="numeric_scaled", withMean=True)
    indexer = StringIndexer(
        inputCols=CATEGORICAL, outputCols=[f"{c}_idx" for c in CATEGORICAL], handleInvalid="keep"
    )
    encoder = OneHotEncoder(
        inputCols=[f"{c}_idx" for c in CATEGORICAL],
        outputCols=[f"{c}_ohe" for c in CATEGORICAL],
        dropLast=True,
    )
    features = VectorAssembler(
        inputCols=["numeric_scaled", *[f"{c}_ohe" for c in CATEGORICAL]], outputCol="features"
    )
    return [derive, imputer, numeric_vector, scaler, indexer, encoder, features]


def build_pipeline(standardization: bool = True, max_iter: int = MAX_ITER) -> Pipeline:
    model = LogisticRegression(
        featuresCol="features",
        labelCol=LABEL,
        family="binomial",
        regParam=REG_PARAM,
        elasticNetParam=0.0,
        maxIter=max_iter,
        standardization=standardization,
    )
    return Pipeline(stages=[*feature_stages(), model])


def predict(model: PipelineModel, df: DataFrame) -> np.ndarray:
    probability = vector_to_array("probability")[1].alias("p")
    return model.transform(df.coalesce(1)).select(probability).toPandas()["p"].to_numpy()
