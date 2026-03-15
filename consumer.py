import json
import os
import random
import threading

import boto3
import uvicorn
from dotenv import load_dotenv
from fastapi import FastAPI

from db import get_db, init_consumer_db

load_dotenv()
app = FastAPI(title="Consumer")

sqs = boto3.client("sqs")

QUEUE_URLS = {
    "queue-a-topic-1": os.environ["QUEUE_A_TOPIC1_URL"],
    "queue-a-topic-2": os.environ["QUEUE_A_TOPIC2_URL"],
    "queue-b-topic-2": os.environ["QUEUE_B_TOPIC2_URL"],
}


@app.on_event("startup")
def startup():
    init_consumer_db()
    for queue_name, handler in [
        ("queue-a-topic-1", handle_queue_a_topic1),
        ("queue-a-topic-2", handle_queue_a_topic2),
        ("queue-b-topic-2", handle_queue_b_topic2),
    ]:
        for _ in range(20):
            threading.Thread(target=poll, args=(queue_name, handler), daemon=True).start()


def poll(queue_name: str, handler):
    queue_url = QUEUE_URLS[queue_name]
    while True:
        response = sqs.receive_message(
            QueueUrl=queue_url,
            MaxNumberOfMessages=10,
            WaitTimeSeconds=20,
        )
        for msg in response.get("Messages", []):
            body = json.loads(msg["Body"])
            content = body.get("Message", msg["Body"])
            try:
                handler(msg["MessageId"], content)
                sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=msg["ReceiptHandle"])
            except Exception as e:
                print(f"[{queue_name}] failed to process message {msg['MessageId']}: {e} — returning to queue")
                sqs.change_message_visibility(QueueUrl=queue_url, ReceiptHandle=msg["ReceiptHandle"], VisibilityTimeout=0)


@app.get("/messages")
def list_messages():
    with get_db() as conn:
        rows = conn.execute("SELECT * FROM consumed_messages ORDER BY consumed_at DESC").fetchall()
        duplicate_count = conn.execute("""
            SELECT COUNT(*) FROM consumed_messages
            WHERE idempotency_key IN (
                SELECT idempotency_key FROM consumed_messages GROUP BY idempotency_key HAVING COUNT(*) > 1
            )
        """).fetchone()[0]
    return {"duplicate_count": duplicate_count, "messages": [dict(r) for r in rows]}


def handle_queue_a_topic1(message_id: str, content: str):
    print(f"[queue-a-topic-1] {message_id}: {content}")
    idempotency_key = f'event1-handle_queue_a_topic1-{message_id}'
    with get_db() as conn:
        if conn.execute("SELECT 1 FROM consumed_messages WHERE idempotency_key = ?", (idempotency_key,)).fetchone():
            print(f"[queue-a-topic-1] duplicate message {message_id}, skipping")
            return
        conn.execute("INSERT INTO consumed_messages (idempotency_key) VALUES (?)", (idempotency_key,))
    if random.random() < 0.5:
        raise Exception(f"[queue-a-topic-1] simulated crash for message {message_id}")


def handle_queue_a_topic2(message_id: str, content: str):
    print(f"[queue-a-topic-2] {message_id}: {content}")
    idempotency_key = f'event2-handle_queue_a_topic2-{message_id}'
    with get_db() as conn:
        if conn.execute("SELECT 1 FROM consumed_messages WHERE idempotency_key = ?", (idempotency_key,)).fetchone():
            print(f"[queue-a-topic-2] duplicate message {message_id}, skipping")
            return
        conn.execute("INSERT INTO consumed_messages (idempotency_key) VALUES (?)", (idempotency_key,))
    if random.random() < 0.5:
        raise Exception(f"[queue-a-topic-2] simulated crash for message {message_id}")


def handle_queue_b_topic2(message_id: str, content: str):
    print(f"[queue-b-topic-2] {message_id}: {content}")
    idempotency_key = f'event2-handle_queue_b_topic2-{message_id}'
    with get_db() as conn:
        if conn.execute("SELECT 1 FROM consumed_messages WHERE idempotency_key = ?", (idempotency_key,)).fetchone():
            print(f"[queue-b-topic-2] duplicate message {message_id}, skipping")
            return
        conn.execute("INSERT INTO consumed_messages (idempotency_key) VALUES (?)", (idempotency_key,))
    if random.random() < 0.5:
        raise Exception(f"[queue-b-topic-2] simulated crash for message {message_id}")


if __name__ == "__main__":
    uvicorn.run("consumer:app", host="0.0.0.0", port=8001, reload=True, reload_excludes=[".venv"])
