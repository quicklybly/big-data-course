CREATE KEYSPACE IF NOT EXISTS messenger
    WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1};

USE messenger;

CREATE TABLE IF NOT EXISTS chat_members (
    chat_id   uuid,
    user_id   uuid,
    role      text,
    joined_at timestamp,
    PRIMARY KEY ((chat_id), user_id)
);

CREATE TABLE IF NOT EXISTS user_chats (
    user_id              uuid,
    chat_id              uuid,
    joined_at            timestamp,
    last_read_message_id uuid,
    PRIMARY KEY ((user_id), chat_id)
);

CREATE TABLE IF NOT EXISTS chats (
    chat_id         uuid,
    name            text,
    created_at      timestamp,
    last_message_id uuid,
    PRIMARY KEY ((chat_id))
);

CREATE TABLE IF NOT EXISTS messages (
    chat_id    uuid,
    bucket     int,
    message_id uuid,
    author_id  uuid,
    text       text,
    edited_at  timestamp,
    deleted    boolean,
    PRIMARY KEY ((chat_id, bucket), message_id)
) WITH CLUSTERING ORDER BY (message_id DESC);

CREATE TABLE IF NOT EXISTS chat_buckets (
    chat_id uuid,
    bucket  int,
    PRIMARY KEY ((chat_id), bucket)
) WITH CLUSTERING ORDER BY (bucket DESC);
