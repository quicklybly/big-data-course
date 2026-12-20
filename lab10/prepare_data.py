import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from common import LABEL, RAW_FEATURES, SEED, TEST, TRAIN
from download_data import RAW

ROW_GROUP = 50_000
TEST_FRACTION = 0.2


def clean(df: pd.DataFrame) -> pd.DataFrame:
    minutes = (df.tpep_dropoff_datetime - df.tpep_pickup_datetime).dt.total_seconds() / 60
    steps = {
        "оплата картой": df.payment_type == 1,
        "RatecodeID != 99": df.RatecodeID != 99,
        "посадка в январе 2024": df.tpep_pickup_datetime.between(
            "2024-01-01", "2024-02-01", inclusive="left"
        ),
        "длительность 1-180 мин": minutes.between(1, 180),
        "расстояние (0, 100] миль": (df.trip_distance > 0) & (df.trip_distance <= 100),
        "тариф (0, 500] $": (df.fare_amount > 0) & (df.fare_amount <= 500),
        "скорость <= 100 миль/ч": df.trip_distance / (minutes / 60) <= 100,
        "чаевые >= 0": df.tip_amount >= 0,
    }
    mask = pd.Series(True, index=df.index)
    print(f"{'исходные данные':<28}{len(df):>10,}")
    for name, condition in steps.items():
        mask &= condition
        print(f"{name:<28}{mask.sum():>10,}")
    df = df[mask].copy()
    df[LABEL] = (df.tip_amount > 0).astype("float64")
    df["passenger_count"] = df.passenger_count.mask(df.passenger_count == 0)
    df["RatecodeID"] = df.RatecodeID.astype("int32")
    return df[[*RAW_FEATURES, LABEL]]


def main() -> None:
    df = clean(pd.read_parquet(RAW)).sample(frac=1, random_state=SEED).reset_index(drop=True)
    n_test = int(len(df) * TEST_FRACTION)
    test, train = df[:n_test], df[n_test:]

    test.to_parquet(TEST, index=False, row_group_size=ROW_GROUP)
    for name, rows in (("100k", 100_000), ("1m", 1_000_000), ("full", len(train))):
        train[:rows].to_parquet(TRAIN[name], index=False, row_group_size=ROW_GROUP)

    table = pa.Table.from_pandas(train, preserve_index=False)
    with pq.ParquetWriter(TRAIN["full_x5"], table.schema) as writer:
        for _ in range(5):
            writer.write_table(table, row_group_size=ROW_GROUP)

    print(f"train: {len(train):,}, доля label=1: {train[LABEL].mean():.4f}")
    print(f"test:  {len(test):,}, доля label=1: {test[LABEL].mean():.4f}")


if __name__ == "__main__":
    main()
