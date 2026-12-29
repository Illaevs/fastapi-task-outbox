"""One transaction per request, including the event that a worker will publish."""
from contextlib import asynccontextmanager
import os
from pathlib import Path
from typing import Annotated
from uuid import uuid4

from fastapi import FastAPI, Header, HTTPException, Response
from pydantic import BaseModel, StringConstraints
import psycopg


def connect():
    return psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=5)


def initialize():
    with connect() as db:
        # Worker and API may start simultaneously.
        db.execute("SELECT pg_advisory_xact_lock(17422)")
        db.execute(Path(__file__).with_name("schema.sql").read_text())


@asynccontextmanager
async def lifespan(app):
    initialize()
    yield


app = FastAPI(title="Task outbox", lifespan=lifespan)


class Task(BaseModel):
    title: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=160)]


@app.post("/tasks", status_code=201)
def create_task(
    task: Task,
    response: Response,
    idempotency_key: Annotated[str, Header(min_length=1, max_length=80, pattern=r"^[A-Za-z0-9._-]+$")],
):
    with connect() as db:
        created = db.execute(
            """INSERT INTO task (id, client_key, title) VALUES (%s,%s,%s)
               ON CONFLICT (client_key) DO NOTHING RETURNING id""",
            (uuid4(), idempotency_key, task.title),
        ).fetchone()
        if created:
            task_id = created[0]
            db.execute("INSERT INTO outbox (event_id, task_id) VALUES (%s,%s)", (uuid4(), task_id))
        else:
            task_id, title = db.execute(
                "SELECT id,title FROM task WHERE client_key=%s", (idempotency_key,)
            ).fetchone()
            if title != task.title:
                raise HTTPException(409, "Idempotency-Key already bound to another task")
            response.status_code = 200
    return {"id": str(task_id), "title": task.title}
