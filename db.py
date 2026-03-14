import sqlite3
from contextlib import contextmanager

DB_PATH = "fanout.db"


def get_connection() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


@contextmanager
def get_db():
    conn = get_connection()
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_producer_db():
    with get_db() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS outbox (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                content TEXT NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)


def init_consumer_db():
    with get_db() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS consumed_messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                message_id INTEGER NOT NULL,
                status TEXT NOT NULL DEFAULT 'processed',
                consumed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
