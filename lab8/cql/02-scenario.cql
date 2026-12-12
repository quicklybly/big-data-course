-- alice:  6018366c-f658-47a7-9ed3-4fe53a096533
-- dave:   6694f229-359b-4548-81a0-d5b3ffc6e35c
-- Лаба 8: 7cc661e9-7589-4a4a-87c1-5471a4517d6c
-- Семья:  6aff8737-683b-4eb1-b230-8da69062206b

USE messenger;

-- Alice открывает приложение

-- Q1
SELECT chat_id, last_read_message_id
FROM user_chats
WHERE user_id = 6018366c-f658-47a7-9ed3-4fe53a096533;

-- Q2
SELECT chat_id, name, last_message_id
FROM chats
WHERE chat_id IN (7cc661e9-7589-4a4a-87c1-5471a4517d6c, 6aff8737-683b-4eb1-b230-8da69062206b);

-- Alice открывает чат "Лаба 8"

-- Q3
SELECT role
FROM chat_members
WHERE chat_id = 7cc661e9-7589-4a4a-87c1-5471a4517d6c
  AND user_id = 6018366c-f658-47a7-9ed3-4fe53a096533;

-- Q4
SELECT bucket
FROM chat_buckets
WHERE chat_id = 7cc661e9-7589-4a4a-87c1-5471a4517d6c
LIMIT 10;

-- Q5
SELECT message_id, author_id, text, edited_at, deleted
FROM messages
WHERE chat_id = 7cc661e9-7589-4a4a-87c1-5471a4517d6c
  AND bucket = 2079
LIMIT 5;

-- Q6
UPDATE user_chats USING TIMESTAMP 1796817618778000
SET last_read_message_id = 01a25aad-075a-7d61-a46c-8e862b8f6916
WHERE user_id = 6018366c-f658-47a7-9ed3-4fe53a096533
  AND chat_id = 7cc661e9-7589-4a4a-87c1-5471a4517d6c;

-- Alice листает историю вверх

-- Q7
SELECT message_id, author_id, text, edited_at, deleted
FROM messages
WHERE chat_id = 7cc661e9-7589-4a4a-87c1-5471a4517d6c
  AND bucket = 2079
  AND message_id < 01a24480-3044-7a84-8770-d71f65718ddc
LIMIT 5;

-- бакет 2079 закончился, страница добирается из следующего непустого бакета (Q5 с bucket = 2078)
SELECT message_id, author_id, text, edited_at, deleted
FROM messages
WHERE chat_id = 7cc661e9-7589-4a4a-87c1-5471a4517d6c
  AND bucket = 2078
LIMIT 2;

-- Alice отправляет сообщение (Q3, Q8, Q9)

-- Q8, только если бэкенд ещё не видел этот бакет у чата
INSERT INTO chat_buckets (chat_id, bucket)
VALUES (7cc661e9-7589-4a4a-87c1-5471a4517d6c, 2079);

-- Q9
BEGIN BATCH
    INSERT INTO messages (chat_id, bucket, message_id, author_id, text, deleted)
    VALUES (7cc661e9-7589-4a4a-87c1-5471a4517d6c, 2079, 01a269b1-f500-7abc-9234-567890abcdef,
            6018366c-f658-47a7-9ed3-4fe53a096533, 'сдал лабу', false);

    UPDATE chats
    SET last_message_id = 01a269b1-f500-7abc-9234-567890abcdef
    WHERE chat_id = 7cc661e9-7589-4a4a-87c1-5471a4517d6c;

    UPDATE user_chats USING TIMESTAMP 1797069600000000
    SET last_read_message_id = 01a269b1-f500-7abc-9234-567890abcdef
    WHERE user_id = 6018366c-f658-47a7-9ed3-4fe53a096533
      AND chat_id = 7cc661e9-7589-4a4a-87c1-5471a4517d6c;
APPLY BATCH;

-- запоздавший повтор первого Q6: timestamp меньше, маркер не откатывается
UPDATE user_chats USING TIMESTAMP 1796817618778000
SET last_read_message_id = 01a25aad-075a-7d61-a46c-8e862b8f6916
WHERE user_id = 6018366c-f658-47a7-9ed3-4fe53a096533
  AND chat_id = 7cc661e9-7589-4a4a-87c1-5471a4517d6c;

-- Alice редактирует сообщение (Q3, затем Q10, Q11)

SELECT role
FROM chat_members
WHERE chat_id = 7cc661e9-7589-4a4a-87c1-5471a4517d6c
  AND user_id = 6018366c-f658-47a7-9ed3-4fe53a096533;

-- Q10
SELECT author_id
FROM messages
WHERE chat_id = 7cc661e9-7589-4a4a-87c1-5471a4517d6c
  AND bucket = 2079
  AND message_id = 01a269b1-f500-7abc-9234-567890abcdef;

-- Q11
UPDATE messages
SET text = 'сдал лабу 8', edited_at = '2026-12-12 10:01:00+0000'
WHERE chat_id = 7cc661e9-7589-4a4a-87c1-5471a4517d6c
  AND bucket = 2079
  AND message_id = 01a269b1-f500-7abc-9234-567890abcdef;

-- Dave отправляет сообщение в "Семья" (Q3, Q9; бакет 2079 у чата уже есть)

SELECT role
FROM chat_members
WHERE chat_id = 6aff8737-683b-4eb1-b230-8da69062206b
  AND user_id = 6694f229-359b-4548-81a0-d5b3ffc6e35c;

BEGIN BATCH
    INSERT INTO messages (chat_id, bucket, message_id, author_id, text, deleted)
    VALUES (6aff8737-683b-4eb1-b230-8da69062206b, 2079, 01a269b3-c9c0-7def-8123-456789abcdef,
            6694f229-359b-4548-81a0-d5b3ffc6e35c, 'ужин в 8', false);

    UPDATE chats
    SET last_message_id = 01a269b3-c9c0-7def-8123-456789abcdef
    WHERE chat_id = 6aff8737-683b-4eb1-b230-8da69062206b;

    UPDATE user_chats USING TIMESTAMP 1797069720000000
    SET last_read_message_id = 01a269b3-c9c0-7def-8123-456789abcdef
    WHERE user_id = 6694f229-359b-4548-81a0-d5b3ffc6e35c
      AND chat_id = 6aff8737-683b-4eb1-b230-8da69062206b;
APPLY BATCH;

-- Alice возвращается к списку чатов (Q1, Q2): "Семья" теперь выше "Лаба 8"

SELECT chat_id, last_read_message_id
FROM user_chats
WHERE user_id = 6018366c-f658-47a7-9ed3-4fe53a096533;

SELECT chat_id, name, last_message_id
FROM chats
WHERE chat_id IN (7cc661e9-7589-4a4a-87c1-5471a4517d6c, 6aff8737-683b-4eb1-b230-8da69062206b);
