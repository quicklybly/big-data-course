import argparse
import json
import random
import signal
import time
import uuid
from datetime import datetime, timedelta, timezone

from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

USERS = [f"user-{i:03d}" for i in range(100)]

CATEGORIES = [
    ("groceries", 900, 0.40),
    ("transport", 300, 0.30),
    ("restaurants", 1500, 0.20),
    ("electronics", 20000, 0.10),
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="127.0.0.1:9092")
    parser.add_argument("--topic", default="payments")
    parser.add_argument("--partitions", type=int, default=3, help="used only when the topic is created")
    parser.add_argument("--rate", type=float, default=10, help="events per second")
    parser.add_argument("--count", type=int, help="stop after N events, runs forever by default")
    parser.add_argument("--late-share", type=float, default=0.1, help="share of late events, 0..1")
    parser.add_argument("--late-min", type=float, default=30, help="minimum delay, seconds")
    parser.add_argument("--late-max", type=float, default=180, help="maximum delay, seconds")
    parser.add_argument("--seed", type=int, help="reproducible data (except event_time)")
    args = parser.parse_args()

    if args.rate <= 0:
        parser.error("--rate must be > 0")
    if args.partitions < 1:
        parser.error("--partitions must be >= 1")
    if args.count is not None and args.count < 1:
        parser.error("--count must be >= 1")
    if not 0 <= args.late_share <= 1:
        parser.error("--late-share must be within 0..1")
    if not 0 <= args.late_min <= args.late_max:
        parser.error("required: 0 <= --late-min <= --late-max")
    return args


def ensure_topic(bootstrap: str, topic: str, partitions: int) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    if topic in admin.list_topics(timeout=10).topics:
        return
    future = admin.create_topics(
        [NewTopic(topic, num_partitions=partitions, replication_factor=1)], request_timeout=10
    )[topic]
    try:
        future.result()
        print(f"topic {topic} created, partitions: {partitions}")
    except KafkaException as e:
        if e.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise


def make_payment(rng: random.Random, args: argparse.Namespace) -> tuple[dict, float]:
    delay = rng.uniform(args.late_min, args.late_max) if rng.random() < args.late_share else 0.0
    event_time = datetime.now(timezone.utc) - timedelta(seconds=delay)
    category, mean_amount, _ = rng.choices(CATEGORIES, weights=[c[2] for c in CATEGORIES])[0]
    payment = {
        "event_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
        "event_time": event_time.isoformat(timespec="milliseconds"),
        "user_id": rng.choice(USERS),
        "category": category,
        "amount": round(mean_amount * rng.uniform(0.2, 1.8), 2),
    }
    return payment, delay


def main() -> None:
    args = parse_args()
    ensure_topic(args.bootstrap, args.topic, args.partitions)

    rng = random.Random(args.seed)
    producer = Producer({"bootstrap.servers": args.bootstrap, "acks": "all", "enable.idempotence": True})

    running = True
    sent = late = delivered = failed = 0

    def stop(*_) -> None:
        nonlocal running
        running = False

    def on_delivery(err, _msg) -> None:
        nonlocal delivered, failed
        if err is None:
            delivered += 1
        else:
            failed += 1
            print(f"delivery failed: {err}")

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    print(f"sending to {args.topic}: {args.rate:g} events/s, late {args.late_share:.0%}, Ctrl+C to stop")
    next_send = last_report = time.monotonic()
    while running and (args.count is None or sent < args.count):
        payment, delay = make_payment(rng, args)
        key, value = payment["user_id"], json.dumps(payment)
        while True:
            try:
                producer.produce(args.topic, key=key, value=value, on_delivery=on_delivery)
                break
            except BufferError:
                producer.poll(0.5)
        sent += 1
        late += delay > 0

        now = time.monotonic()
        if now - last_report >= 5:
            print(f"sent {sent}, delivered {delivered}, late {late}")
            last_report = now

        next_send = max(next_send + 1 / args.rate, now)
        producer.poll(0)
        time.sleep(max(0.0, next_send - time.monotonic()))

    not_flushed = producer.flush(30)
    print(f"total: sent {sent}, delivered {delivered}, late {late}, errors {failed + not_flushed}")
    if failed or not_flushed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
