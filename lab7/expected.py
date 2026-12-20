import argparse

from payments import KAFKA, aggregate, create_session, parse, save


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run", required=True, help="result label")
    parser.add_argument("--topic", default="payments")
    args = parser.parse_args()

    spark = create_session("lab7-expected")
    raw = spark.read.format("kafka").option("kafka.bootstrap.servers", KAFKA).option("subscribe", args.topic).load()
    save(aggregate(parse(raw)), args.run, 0)
    spark.stop()


if __name__ == "__main__":
    main()
