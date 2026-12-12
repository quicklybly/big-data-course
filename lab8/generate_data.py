"""
python3 generate_data.py
docker exec lr8-cassandra cqlsh -f /data/data.cql
"""

import argparse
import random
import uuid
from datetime import datetime, timedelta, timezone

SEED = 8
END = datetime(2026, 12, 10, tzinfo=timezone.utc)
BUCKET_DAYS = 10

USERS = ["alice", "bob", "carol", "dave"]

# name, members (first is owner), message count, span of history in days
CHATS = [
    ("Лаба 8", ["alice", "bob", "carol"], 20, 25),
    ("Семья", ["alice", "dave"], 15, 15),
    ("Тихий чат", ["bob", "dave"], 10, 120),
]

PHRASES = [
    "привет", "как дела?", "норм", "кто делал лабу?", "я сделал", "скинь ссылку",
    "созвон в 7?", "ок", "посмотри compose", "cassandra поднялась", "а partition key какой?",
    "chat_id и bucket", "логично", "го", "спасибо!",
]

rng = random.Random(SEED)


def uuid4() -> uuid.UUID:
    return uuid.UUID(int=rng.getrandbits(128), version=4)


def uuid7(ts: datetime) -> uuid.UUID:
    ms = int(ts.timestamp() * 1000)
    value = (ms << 80) | (0x7 << 76) | (rng.getrandbits(12) << 64) | (0b10 << 62) | rng.getrandbits(62)
    return uuid.UUID(int=value)


def bucket(ts: datetime) -> int:
    return int(ts.timestamp()) // 86400 // BUCKET_DAYS


def cql_ts(ts: datetime) -> str:
    return f"'{ts.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}+0000'"


def cql_str(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


def generate() -> list[str]:
    lines = ["USE messenger;", ""]
    user_ids = {name: uuid4() for name in USERS}
    lines += [f"-- {name}: {uid}" for name, uid in user_ids.items()] + [""]

    for chat_name, members, n_messages, span_days in CHATS:
        chat_id = uuid4()
        created_at = END - timedelta(days=span_days + 1)
        lines.append(f"-- {chat_name}: {chat_id}")
        lines.append(
            f"INSERT INTO chats (chat_id, name, created_at) "
            f"VALUES ({chat_id}, {cql_str(chat_name)}, {cql_ts(created_at)});"
        )

        for i, member in enumerate(members):
            uid, role = user_ids[member], "owner" if i == 0 else "member"
            lines += [
                "BEGIN BATCH",
                f"  INSERT INTO chat_members (chat_id, user_id, role, joined_at) "
                f"VALUES ({chat_id}, {uid}, '{role}', {cql_ts(created_at)});",
                f"  INSERT INTO user_chats (user_id, chat_id, joined_at) "
                f"VALUES ({uid}, {chat_id}, {cql_ts(created_at)});",
                "APPLY BATCH;",
            ]

        message_ids, buckets = [], set()
        times = sorted(END - timedelta(seconds=rng.uniform(0, span_days * 86400)) for _ in range(n_messages))
        for ts in times:
            message_id, b = uuid7(ts), bucket(ts)
            author = user_ids[rng.choice(members)]
            if b not in buckets:
                buckets.add(b)
                lines.append(f"INSERT INTO chat_buckets (chat_id, bucket) VALUES ({chat_id}, {b});")
            lines += [
                "BEGIN BATCH",
                f"  INSERT INTO messages (chat_id, bucket, message_id, author_id, text, deleted) "
                f"VALUES ({chat_id}, {b}, {message_id}, {author}, {cql_str(rng.choice(PHRASES))}, false);",
                f"  UPDATE chats SET last_message_id = {message_id} WHERE chat_id = {chat_id};",
                "APPLY BATCH;",
            ]
            message_ids.append(message_id)

        for member in members:
            read = rng.choice(message_ids)
            lines.append(
                f"UPDATE user_chats USING TIMESTAMP {read.int >> 80}000 SET last_read_message_id = {read} "
                f"WHERE user_id = {user_ids[member]} AND chat_id = {chat_id};"
            )
        lines.append("")
    return lines


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default="data/data.cql")
    args = parser.parse_args()
    with open(args.out, "w", encoding="utf-8") as f:
        f.write("\n".join(generate()))
    print(f"written {args.out}")


if __name__ == "__main__":
    main()
