from pathlib import Path

import psycopg
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

ROOT = Path(__file__).parent
KAFKA = "127.0.0.1:9092"
POSTGRES = "postgresql://lab7:lab7@127.0.0.1:5437/payments"
SCHEMA = "event_id STRING, event_time TIMESTAMP, user_id STRING, category STRING, amount DECIMAL(12, 2)"

UPSERT = """
INSERT INTO payment_windows (run, window_start, category, payments, amount, batch_id)
VALUES (%s, to_timestamp(%s), %s, %s, %s, %s)
ON CONFLICT (run, window_start, category) DO UPDATE
SET payments = EXCLUDED.payments, amount = EXCLUDED.amount, batch_id = EXCLUDED.batch_id
"""


def create_session(app: str) -> SparkSession:
    return (
        SparkSession.builder.master("local[3]")
        .appName(app)
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0")
        .config("spark.sql.shuffle.partitions", 3)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.log.level", "ERROR")
        .getOrCreate()
    )


def parse(raw: DataFrame) -> DataFrame:
    return raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e")).select("e.*")


def aggregate(events: DataFrame) -> DataFrame:
    return events.groupBy(F.window("event_time", "1 minute"), "category").agg(
        F.count("*").alias("payments"), F.sum("amount").alias("amount")
    )


def save(windows: DataFrame, run: str, batch_id: int) -> None:
    rows = windows.select(
        F.unix_timestamp("window.start").alias("window_start"), "category", "payments", "amount"
    ).collect()
    with psycopg.connect(POSTGRES) as conn, conn.cursor() as cur:
        cur.executemany(UPSERT, [(run, *row, batch_id) for row in rows])
