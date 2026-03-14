import os
from typing import Literal

import boto3
import uvicorn
from dotenv import load_dotenv

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from db import get_db, init_producer_db

load_dotenv()
app = FastAPI(title="Producer")

sns = boto3.client("sns")

TOPIC_ARNS = {
    "topic1": os.environ["TOPIC1_ARN"],
    "topic2": os.environ["TOPIC2_ARN"],
    "topic3": os.environ["TOPIC3_ARN"],
}


@app.on_event("startup")
def startup():
    init_producer_db()


class MessageIn(BaseModel):
    content: str
    topic: Literal["topic1", "topic2", "topic3"]


@app.post("/messages", status_code=201)
def create_message(body: MessageIn):
    with get_db() as conn:
        cursor = conn.execute(
            "INSERT INTO outbox (content) VALUES (?)", (body.content,)
        )
        row = conn.execute(
            "SELECT * FROM outbox WHERE id = ?", (cursor.lastrowid,)
        ).fetchone()

    sns.publish(
        TopicArn=TOPIC_ARNS[body.topic],
        Message=body.content,
    )

    return dict(row)


@app.get("/messages")
def list_messages():
    with get_db() as conn:
        rows = conn.execute("SELECT * FROM outbox ORDER BY created_at DESC").fetchall()
    return [dict(r) for r in rows]


@app.get("/messages/{message_id}")
def get_message(message_id: int):
    with get_db() as conn:
        row = conn.execute(
            "SELECT * FROM outbox WHERE id = ?", (message_id,)
        ).fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="Message not found")
    return dict(row)


if __name__ == "__main__":
    uvicorn.run("producer:app", host="0.0.0.0", port=8000, reload=True, reload_excludes=[".venv"])
