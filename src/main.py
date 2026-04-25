import asyncio
import json
import logging
import os
import sqlite3
import time
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any

from fastapi import FastAPI
from pydantic import BaseModel, Field


logger = logging.getLogger("uts_aggregator")


class Event(BaseModel):
    topic: str = Field(min_length=1)
    event_id: str = Field(min_length=1)
    timestamp: datetime
    source: str = Field(min_length=1)
    payload: dict[str, Any]


class DedupStore:
    def __init__(self, db_path: str):
        db_dir = os.path.dirname(db_path)
        if db_dir:
            os.makedirs(db_dir, exist_ok=True)
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS processed_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                topic TEXT NOT NULL,
                event_id TEXT NOT NULL,
                event_json TEXT NOT NULL,
                processed_at TEXT NOT NULL,
                UNIQUE(topic, event_id)
            )
            """
        )
        self._conn.commit()

    def close(self) -> None:
        self._conn.close()

    def try_insert(self, topic: str, event_id: str, event_json: str, processed_at: str) -> bool:
        try:
            self._conn.execute(
                "INSERT INTO processed_events (topic, event_id, event_json, processed_at) VALUES (?, ?, ?, ?)",
                (topic, event_id, event_json, processed_at),
            )
            self._conn.commit()
            return True
        except sqlite3.IntegrityError:
            return False

    def list_events(self, topic: str | None = None) -> list[dict[str, Any]]:
        if topic:
            rows = self._conn.execute(
                "SELECT event_json FROM processed_events WHERE topic = ? ORDER BY id ASC",
                (topic,),
            ).fetchall()
        else:
            rows = self._conn.execute(
                "SELECT event_json FROM processed_events ORDER BY id ASC"
            ).fetchall()

        return [json.loads(row[0]) for row in rows]


def _event_to_json_dict(event: Event) -> dict[str, Any]:
    if hasattr(event, "model_dump"):
        return event.model_dump(mode="json")
    data = event.dict()
    if isinstance(data.get("timestamp"), datetime):
        data["timestamp"] = data["timestamp"].isoformat()
    return data


def create_app(db_path: str | None = None) -> FastAPI:
    db_path = db_path or os.getenv("DEDUP_DB_PATH", "dedup.db")

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.queue = asyncio.Queue()
        app.state.lock = asyncio.Lock()
        app.state.store = DedupStore(db_path)
        app.state.received = 0
        app.state.unique_processed = 0
        app.state.duplicate_dropped = 0
        app.state.topics = set()
        app.state.start_time = time.time()

        app.state.consumer_task = asyncio.create_task(_consumer(app))
        try:
            yield
        finally:
            app.state.consumer_task.cancel()
            try:
                await app.state.consumer_task
            except asyncio.CancelledError:
                pass
            app.state.store.close()

    app = FastAPI(lifespan=lifespan)

    @app.get("/")
    async def read_root():
        return {"message": "UTS SISTER"}

    @app.post("/publish")
    async def publish_event(data: list[Event] | Event):
        if isinstance(data, Event):
            data = [data]

        async with app.state.lock:
            for event in data:
                app.state.received += 1
                app.state.topics.add(event.topic)

        for event in data:
            await app.state.queue.put(_event_to_json_dict(event))

        return {"status": "queued"}

    @app.get("/events")
    async def get_events(topic: str | None = None):
        async with app.state.lock:
            events = app.state.store.list_events(topic=topic)
        return {"events": events}

    @app.get("/stats")
    async def get_stats():
        async with app.state.lock:
            return {
                "received": app.state.received,
                "unique_processed": app.state.unique_processed,
                "duplicate_dropped": app.state.duplicate_dropped,
                "topics": list(app.state.topics),
                "uptime": time.time() - app.state.start_time,
            }

    return app


async def _consumer(app: FastAPI) -> None:
    while True:
        event = await app.state.queue.get()
        try:
            topic = event.get("topic")
            event_id = event.get("event_id")
            processed_at = datetime.utcnow().replace(microsecond=0).isoformat() + "Z"
            event_json = json.dumps(event, separators=(",", ":"), ensure_ascii=False)

            async with app.state.lock:
                inserted = app.state.store.try_insert(topic, event_id, event_json, processed_at)
                if inserted:
                    app.state.unique_processed += 1
                else:
                    app.state.duplicate_dropped += 1
                    logger.info("Duplicate dropped topic=%s event_id=%s", topic, event_id)
        finally:
            app.state.queue.task_done()


app = create_app()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    import uvicorn

    uvicorn.run("src.main:app", host="0.0.0.0", port=int(os.getenv("PORT", "8080")))