from pyspark.ml import Pipeline

import spark_pipeline
from common import LABEL, TRAIN

spark = spark_pipeline.create_session(cores=18)
train = spark.read.parquet(str(TRAIN["full"]))
features = Pipeline(stages=spark_pipeline.feature_stages()).fit(train).transform(train)
features = features.select("features", LABEL).cache()

print("| standardization | maxIter | итераций | objective |")
print("|---|---:|---:|---:|")
for standardization, max_iter in ((False, 100), (False, 1000), (True, 100)):
    lr = spark_pipeline.build_pipeline(standardization, max_iter).getStages()[-1]
    summary = lr.fit(features).summary
    objective = summary.objectiveHistory[-1]
    print(f"| {standardization} | {max_iter} | {summary.totalIterations} | {objective:.6f} |")
spark.stop()
