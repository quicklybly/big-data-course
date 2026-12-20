import json
import logging
import os
from datetime import timedelta
from pathlib import Path

import pandas as pd
import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import CronDataIntervalTimetable, Variable, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException

log = logging.getLogger(__name__)

DATA = Path(os.environ["LAB_DATA_DIR"])
SOURCE = Path(os.environ["LAB_SOURCE_FILE"])

PICKUP, DROPOFF = "tpep_pickup_datetime", "tpep_dropoff_datetime"
COLUMNS = [PICKUP, DROPOFF, "PULocationID", "fare_amount", "total_amount"]
MIN_ROWS = 10_000


def interval() -> tuple[pd.Timestamp, pd.Timestamp]:
    ctx = get_current_context()
    start, end = ctx["data_interval_start"], ctx["data_interval_end"]
    return pd.Timestamp(start).tz_localize(None), pd.Timestamp(end).tz_localize(None)


def day() -> str:
    return f"{interval()[0]:%Y-%m-%d}"


def replace_file(path: Path, write) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp")
    write(tmp)
    tmp.replace(path)
    return str(path)


def read_clean(path: str) -> pd.DataFrame:
    df = pd.read_parquet(path)
    return df[(df.fare_amount > 0) & (df.total_amount > 0) & (df[DROPOFF] > df[PICKUP])]


def fail_if_requested() -> None:
    task_id = get_current_context()["ti"].task_id
    if Variable.get("fail_task", default="") == task_id:
        raise RuntimeError(f"Intentional failure of {task_id}")


def replace_day(table: str, path: str) -> int:
    df = pd.read_parquet(path)
    rows = [(day(), *row) for row in df.astype(object).itertuples(index=False, name=None)]
    columns = ["trip_date", *df.columns]
    insert = f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({', '.join(['%s'] * len(columns))})"
    conn = PostgresHook(postgres_conn_id="mart").get_conn()
    try:
        with conn, conn.cursor() as cur:
            cur.execute(f"DELETE FROM {table} WHERE trip_date = %s", (day(),))
            deleted = cur.rowcount
            cur.executemany(insert, rows)
    finally:
        conn.close()
    log.info("%s during %s: deleted %d, inserted %d", table, day(), deleted, len(rows))
    return len(rows)


def alert(context) -> None:
    ti = context["ti"]
    event = {
        "at": pendulum.now("UTC").isoformat(),
        "dag_id": ti.dag_id,
        "task_id": ti.task_id,
        "run_id": ti.run_id,
        "interval_start": str(context.get("data_interval_start")),
        "try_number": ti.try_number,
        "error": repr(context.get("exception")),
    }
    log.error("ALERT %s", json.dumps(event, ensure_ascii=False))
    with (DATA / "alerts.jsonl").open("a") as f:
        f.write(json.dumps(event, ensure_ascii=False) + "\n")


@dag(
    dag_id="taxi_daily",
    schedule=CronDataIntervalTimetable("@daily", timezone="UTC"),
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    end_date=pendulum.datetime(2024, 1, 31, tz="UTC"),
    catchup=False,
    max_active_runs=3,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=10),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(minutes=10),
        "on_failure_callback": alert,
    },
    tags=["lab9"],
)
def taxi_daily():
    @task
    def extract() -> str:
        start, end = interval()
        df = pd.read_parquet(SOURCE, columns=COLUMNS, filters=[(PICKUP, ">=", start), (PICKUP, "<", end)])
        log.info("[%s, %s): %d rows", start, end, len(df))
        return replace_file(DATA / "raw" / f"{day()}.parquet", lambda p: df.to_parquet(p, index=False))

    @task
    def quality_check(path: str) -> str:
        start, end = interval()
        df = pd.read_parquet(path)
        errors = []
        if len(df) < MIN_ROWS:
            errors.append(f"{len(df)} rows, expected at least {MIN_ROWS}")
        if nulls := {c: int(n) for c, n in df.isna().sum().items() if n}:
            errors.append(f"nulls: {nulls}")
        if outside := int((~df[PICKUP].between(start, end, inclusive="left")).sum()):
            errors.append(f"outside interval: {outside}")
        if errors:
            raise AirflowFailException("; ".join(errors))
        log.info("Quality check passed: %d rows", len(df))
        return path

    @task
    def transform_zones(path: str) -> str:
        fail_if_requested()
        out = (
            read_clean(path)
            .groupby("PULocationID")
            .agg(trips=(PICKUP, "size"), revenue=("total_amount", "sum"), avg_fare=("fare_amount", "mean"))
            .round(2)
            .rename_axis("zone_id")
            .reset_index()
        )
        return replace_file(DATA / "stage" / "zones" / f"{day()}.parquet", lambda p: out.to_parquet(p, index=False))

    @task
    def transform_hours(path: str) -> str:
        fail_if_requested()
        df = read_clean(path)
        df = df.assign(hour=df[PICKUP].dt.hour, minutes=(df[DROPOFF] - df[PICKUP]).dt.total_seconds() / 60)
        out = (
            df.groupby("hour")
            .agg(trips=(PICKUP, "size"), revenue=("total_amount", "sum"), avg_duration_min=("minutes", "mean"))
            .round(2)
            .reset_index()
        )
        return replace_file(DATA / "stage" / "hours" / f"{day()}.parquet", lambda p: out.to_parquet(p, index=False))

    @task
    def load_zones(path: str) -> int:
        return replace_day("mart_zone_daily", path)

    @task
    def load_hours(path: str) -> int:
        return replace_day("mart_hourly", path)

    @task
    def notify(zones: int, hours: int) -> None:
        trips, revenue = PostgresHook(postgres_conn_id="mart").get_first(
            "SELECT sum(trips), sum(revenue) FROM mart_hourly WHERE trip_date = %s", parameters=(day(),)
        )
        text = f"{day()}: marts ready, trips {trips}, revenue ${revenue}, zones {zones}, hours {hours}"
        log.info(text)
        replace_file(DATA / "notifications" / f"{day()}.txt", lambda p: p.write_text(text + "\n"))

    checked = quality_check(extract())
    notify(load_zones(transform_zones(checked)), load_hours(transform_hours(checked)))


taxi_daily()
