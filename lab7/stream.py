import argparse
import signal
import time

from pyspark.sql.streaming import StreamingQueryListener

from payments import KAFKA, ROOT, aggregate, create_session, parse, save


class ProgressLog(StreamingQueryListener):
    def onQueryStarted(self, event) -> None:
        print(f"started query {event.id}", flush=True)

    def onQueryProgress(self, event) -> None:
        p = event.progress
        state = p.stateOperators[0]
        print(
            f"batch={p.batchId} events={p.numInputRows} watermark={p.eventTime.get('watermark')} "
            f"state_rows={state.numRowsTotal} dropped_rows={state.numRowsDroppedByWatermark}",
            flush=True,
        )

    def onQueryIdle(self, event) -> None:
        print("idle", flush=True)

    def onQueryTerminated(self, event) -> None:
        print("terminated", flush=True)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run", required=True, help="result label and checkpoint name")
    parser.add_argument("--topic", default="payments")
    parser.add_argument("--watermark", default="5 minutes")
    parser.add_argument("--trigger", default="5 seconds")
    parser.add_argument("--max-offsets", type=int, default=500, help="events per micro-batch")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = create_session(f"lab7-{args.run}")
    spark.streams.addListener(ProgressLog())

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", args.topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", args.max_offsets)
        .load()
    )
    query = (
        aggregate(parse(raw).withWatermark("event_time", args.watermark))
        .writeStream.queryName(args.run)
        .outputMode("update")
        .trigger(processingTime=args.trigger)
        .option("checkpointLocation", str(ROOT / "data" / "checkpoints" / args.run))
        .foreachBatch(lambda windows, batch_id: save(windows, args.run, batch_id))
        .start()
    )

    stopping = False

    def stop(*_) -> None:
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    while not stopping and not query.awaitTermination(1):
        pass
    while query.isActive and query.status["isTriggerActive"]:
        time.sleep(0.1)
    query.stop()
    spark.stop()


if __name__ == "__main__":
    main()
