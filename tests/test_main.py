import sys, os
import time
from pathlib import Path

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from fastapi.testclient import TestClient
from src.main import create_app


def wait_for_unique(client: TestClient, expected_unique: int, timeout_s: float = 2.0) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        stats = client.get("/stats").json()
        if stats["unique_processed"] >= expected_unique:
            return
        time.sleep(0.01)
    raise AssertionError(f"Timed out waiting for unique_processed >= {expected_unique}")


def make_client(db_path: Path) -> TestClient:
    app = create_app(db_path=str(db_path))
    return TestClient(app)

# =========================
# TEST 1: Publish Event
# =========================
def test_publish_event():
    db_path = Path(".pytest_dedup_1.db")
    if db_path.exists():
        db_path.unlink()
    with make_client(db_path) as client:
        response = client.post(
            "/publish",
            json={
                "topic": "login",
                "event_id": "1",
                "timestamp": "2026-04-23T10:00:00",
                "source": "app",
                "payload": {},
            },
        )
        assert response.status_code == 200
        wait_for_unique(client, expected_unique=1)

# =========================
# TEST 2: GET EVENTS
# =========================
def test_get_events():
    db_path = Path(".pytest_dedup_2.db")
    if db_path.exists():
        db_path.unlink()
    with make_client(db_path) as client:
        response = client.get("/events")
        assert response.status_code == 200

# =========================
# TEST 3: STATS
# =========================
def test_stats():
    db_path = Path(".pytest_dedup_3.db")
    if db_path.exists():
        db_path.unlink()
    with make_client(db_path) as client:
        response = client.get("/stats")
        assert response.status_code == 200

# =========================
# TEST 4: DEDUPLICATION
# =========================
def test_deduplication():
    db_path = Path(".pytest_dedup_4.db")
    if db_path.exists():
        db_path.unlink()
    event = {
        "topic": "login",
        "event_id": "999",
        "timestamp": "2026-04-23T10:00:00",
        "source": "app",
        "payload": {}
    }

    with make_client(db_path) as client:
        client.post("/publish", json=event)
        client.post("/publish", json=event)

        wait_for_unique(client, expected_unique=1)

        stats = client.get("/stats").json()
        assert stats["received"] == 2
        assert stats["unique_processed"] == 1
        assert stats["duplicate_dropped"] == 1

        response = client.get("/events")
        data = response.json()

        events = [e for e in data["events"] if e["event_id"] == "999"]
        assert len(events) == 1

# =========================
# TEST 5: INVALID SCHEMA
# =========================
def test_invalid_event():
    db_path = Path(".pytest_dedup_5.db")
    if db_path.exists():
        db_path.unlink()
    with make_client(db_path) as client:
        response = client.post("/publish", json={"topic": "login"})
        assert response.status_code != 200

# =========================
# TEST 6: STATS CONTENT
# =========================
def test_stats_values():
    db_path = Path(".pytest_dedup_6.db")
    if db_path.exists():
        db_path.unlink()
    with make_client(db_path) as client:
        response = client.get("/stats")
        data = response.json()

        assert "received" in data
        assert "unique_processed" in data
        assert "duplicate_dropped" in data
        assert "topics" in data
        assert "uptime" in data

# =========================
# TEST 7: BATCH PUBLISH
# =========================
def test_batch_publish():
    db_path = Path(".pytest_dedup_7.db")
    if db_path.exists():
        db_path.unlink()
    batch = [
        {
            "topic": "order",
            "event_id": "101",
            "timestamp": "2026-04-23T10:00:00",
            "source": "app",
            "payload": {}
        },
        {
            "topic": "order",
            "event_id": "102",
            "timestamp": "2026-04-23T10:00:00",
            "source": "app",
            "payload": {}
        }
    ]

    with make_client(db_path) as client:
        response = client.post("/publish", json=batch)
        assert response.status_code == 200
        wait_for_unique(client, expected_unique=2)

# =========================
# TEST 8: FILTER TOPIC
# =========================
def test_filter_topic():
    db_path = Path(".pytest_dedup_8.db")
    if db_path.exists():
        db_path.unlink()
    with make_client(db_path) as client:
        client.post(
            "/publish",
            json={
                "topic": "login",
                "event_id": "t1",
                "timestamp": "2026-04-23T10:00:00",
                "source": "app",
                "payload": {},
            },
        )
        client.post(
            "/publish",
            json={
                "topic": "other",
                "event_id": "t2",
                "timestamp": "2026-04-23T10:00:01",
                "source": "app",
                "payload": {},
            },
        )
        wait_for_unique(client, expected_unique=2)

        response = client.get("/events?topic=login")
        assert response.status_code == 200
        data = response.json()
        assert all(e["topic"] == "login" for e in data["events"])


def test_persistence_dedup_store_after_restart():
    db_path = Path(".pytest_dedup_persist.db")
    if db_path.exists():
        db_path.unlink()

    event = {
        "topic": "login",
        "event_id": "persist-1",
        "timestamp": "2026-04-23T10:00:00",
        "source": "app",
        "payload": {},
    }

    with make_client(db_path) as client1:
        client1.post("/publish", json=event)
        wait_for_unique(client1, expected_unique=1)

    with make_client(db_path) as client2:
        client2.post("/publish", json=event)
        stats = client2.get("/stats").json()
        assert stats["received"] == 1
        assert stats["unique_processed"] == 0
        assert stats["duplicate_dropped"] == 1


def test_small_stress_batch_time_bound():
    db_path = Path(".pytest_dedup_stress.db")
    if db_path.exists():
        db_path.unlink()

    n = 500
    dup_every = 5  # 20% duplicates (same id repeats)
    batch = []
    for i in range(n):
        event_id = str(i - (i % dup_every))
        batch.append(
            {
                "topic": "stress",
                "event_id": event_id,
                "timestamp": "2026-04-23T10:00:00",
                "source": "bench",
                "payload": {"i": i},
            }
        )

    with make_client(db_path) as client:
        t0 = time.time()
        response = client.post("/publish", json=batch)
        assert response.status_code == 200
        # Unique ids count is n/dup_every
        expected_unique = n // dup_every
        wait_for_unique(client, expected_unique=expected_unique, timeout_s=5.0)
        elapsed = time.time() - t0
        assert elapsed < 5.0