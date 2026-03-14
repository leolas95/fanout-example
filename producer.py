import uvicorn
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from db import get_db, init_producer_db

app = FastAPI(title="Producer")


@app.on_event("startup")
def startup():
    init_producer_db()


class MessageIn(BaseModel):
    content: str


@app.post("/messages", status_code=201)
def create_message(body: MessageIn):
    with get_db() as conn:
        cursor = conn.execute(
            "INSERT INTO outbox (content) VALUES (?)", (body.content,)
        )
        row = conn.execute(
            "SELECT * FROM outbox WHERE id = ?", (cursor.lastrowid,)
        ).fetchone()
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
