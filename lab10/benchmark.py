import argparse
import json
import statistics
import time

PROCESS_START = time.perf_counter()

from common import LABEL, RESULTS, TEST, TRAIN


class Timer:
    def __init__(self) -> None:
        self.last = time.perf_counter()

    def lap(self) -> float:
        now = time.perf_counter()
        elapsed, self.last = now - self.last, now
        return elapsed


def make_sklearn():
    import pandas as pd
    from sklearn.pipeline import Pipeline

    import sklearn_pipeline

    test = pd.read_parquet(TEST)

    def run(path) -> dict:
        timer = Timer()
        train = pd.read_parquet(path)
        load = timer.lap()
        cpu = time.process_time()
        model = sklearn_pipeline.build_pipeline(len(train)).fit(train, train[LABEL])
        cpu = time.process_time() - cpu
        fit = timer.lap()
        model.predict_proba(test)
        predict = timer.lap()
        # отдельный прогон только подготовки признаков: какую долю fit она занимает
        Pipeline(sklearn_pipeline.feature_steps()).fit_transform(train)
        return {
            "load": load,
            "fit": fit,
            "predict": predict,
            "features": timer.lap(),
            "iterations": int(model[-1].n_iter_[0]),
            "fit_cpu_per_wall": cpu / fit,
        }

    return run


def make_spark(cores: int):
    from pyspark.ml import Pipeline

    import spark_pipeline

    spark = spark_pipeline.create_session(cores)
    test = spark.read.parquet(str(TEST)).cache()
    test.count()

    def execute(df) -> None:
        # noop полностью вычисляет DataFrame, но никуда его не пишет
        df.write.format("noop").mode("overwrite").save()

    def run(path) -> dict:
        timer = Timer()
        # cache + count: как и pandas, держим train в памяти
        train = spark.read.parquet(str(path)).cache()
        train.count()
        load = timer.lap()
        model = spark_pipeline.build_pipeline().fit(train)
        fit = timer.lap()
        execute(model.transform(test).select("probability"))
        predict = timer.lap()
        features = Pipeline(stages=spark_pipeline.feature_stages()).fit(train)
        execute(features.transform(train).select("features", LABEL))
        result = {
            "load": load,
            "fit": fit,
            "predict": predict,
            "features": timer.lap(),
            "iterations": model.stages[-1].summary.totalIterations,
            "partitions": train.rdd.getNumPartitions(),
        }
        train.unpersist(blocking=True)
        return result

    return run


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("engine", choices=["sklearn", "spark"])
    parser.add_argument("--cores", type=int, default=18)
    parser.add_argument("--sizes", default=",".join(TRAIN))
    parser.add_argument("--runs", type=int, default=5)
    args = parser.parse_args()
    name = "sklearn" if args.engine == "sklearn" else f"spark_{args.cores}"
    sizes = args.sizes.split(",")

    run = make_sklearn() if args.engine == "sklearn" else make_spark(args.cores)
    startup = time.perf_counter() - PROCESS_START
    warmup = run(TRAIN[sizes[0]])
    print(f"{name}: старт {startup:.2f} s, первый fit ({sizes[0]}) {warmup['fit']:.2f} s")

    runs: dict[str, list[dict]] = {size: [] for size in sizes}
    for i in range(args.runs):
        for size in sizes:
            result = run(TRAIN[size])
            runs[size].append(result)
            print(i + 1, size, {k: round(v, 2) for k, v in result.items()}, flush=True)

    median = {
        size: {key: statistics.median(r[key] for r in rs) for key in rs[0]}
        for size, rs in runs.items()
    }
    RESULTS.mkdir(exist_ok=True)
    out = {"startup": startup, "warmup": warmup, "median": median, "runs": runs}
    (RESULTS / f"bench_{name}.json").write_text(json.dumps(out, indent=2) + "\n")


if __name__ == "__main__":
    main()
