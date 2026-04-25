import asyncio
import os
import random
from datetime import datetime, timezone

import httpx


def iso8601_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def build_events(total: int, dup_rate: float, topic: str, source: str, seed: int) -> list[dict]:
    if total <= 0:
        return []

    dup_rate = max(0.0, min(0.95, dup_rate))
    unique_count = max(1, int(round(total * (1.0 - dup_rate))))

    rng = random.Random(seed)
    base_ids = [f"{i}" for i in range(unique_count)]

    events: list[dict] = []
    ts = iso8601_now()
    for event_id in base_ids:
        events.append(
            {
                "topic": topic,
                "event_id": event_id,
                "timestamp": ts,
                "source": source,
                "payload": {"kind": "base"},
            }
        )

    remaining = total - unique_count
    for _ in range(remaining):
        event_id = rng.choice(base_ids)
        events.append(
            {
                "topic": topic,
                "event_id": event_id,
                "timestamp": ts,
                "source": source,
                "payload": {"kind": "duplicate"},
            }
        )

    rng.shuffle(events)
    return events


async def main() -> int:
    agg_url = os.getenv("AGG_URL", "http://aggregator:8080")
    total = int(os.getenv("TOTAL_EVENTS", "5000"))
    dup_rate = float(os.getenv("DUP_RATE", "0.2"))
    batch_size = int(os.getenv("BATCH_SIZE", "100"))
    topic = os.getenv("TOPIC", "loadtest")
    source = os.getenv("SOURCE", "publisher")
    seed = int(os.getenv("SEED", "123"))

    events = build_events(total=total, dup_rate=dup_rate, topic=topic, source=source, seed=seed)

    async with httpx.AsyncClient(base_url=agg_url, timeout=30.0) as client:
        for _ in range(50):
            try:
                r = await client.get("/")
                if r.status_code == 200:
                    break
            except Exception:
                pass
            await asyncio.sleep(0.2)

        t0 = asyncio.get_event_loop().time()
        for i in range(0, len(events), batch_size):
            batch = events[i : i + batch_size]
            resp = await client.post("/publish", json=batch)
            resp.raise_for_status()

        await asyncio.sleep(1.0)
        stats = (await client.get("/stats")).json()
        dt = asyncio.get_event_loop().time() - t0

    print("Published:", len(events))
    print("Elapsed_s:", round(dt, 3))
    print("Stats:", stats)
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
