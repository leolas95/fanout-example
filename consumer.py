import uvicorn
from fastapi import FastAPI

from db import init_consumer_db

app = FastAPI(title="Consumer")


@app.on_event("startup")
def startup():
    init_consumer_db()


if __name__ == "__main__":
    uvicorn.run("consumer:app", host="0.0.0.0", port=8001, reload=True, reload_excludes=[".venv"])
