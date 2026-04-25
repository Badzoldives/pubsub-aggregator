# Pub-Sub Log Aggregator (UTS)

## Ringkas
Service aggregator berbasis FastAPI dengan:
- `POST /publish` menerima single/batch event, validasi skema.
- Internal **in-memory queue** + background **consumer**.
- Dedup & idempotency berdasarkan `(topic, event_id)` menggunakan **SQLite lokal** yang persisten.
- `GET /events?topic=...` mengembalikan event unik yang sudah diproses.
- `GET /stats` mengembalikan metrik: `received`, `unique_processed`, `duplicate_dropped`, `topics`, `uptime`.

## Model Event
Minimal payload:
```json
{
  "topic": "string",
  "event_id": "string-unik",
  "timestamp": "ISO8601",
  "source": "string",
  "payload": {}
}
```

## Endpoint
- `POST /publish`
- `GET /events?topic=...`
- `GET /stats`

## Idempotency & Deduplication
- Dedup key: `(topic, event_id)`.
- Store persisten: SQLite file (default `dedup.db`).
- Jika event duplikat diterima ulang, event **tidak diproses ulang** dan dihitung ke `duplicate_dropped`.
- Logging duplikasi: service menulis log `Duplicate dropped ...`.

Konfigurasi path DB:
- `DEDUP_DB_PATH` (default `dedup.db`).

## Reliability (At-least-once)
Simulasi at-least-once cukup dengan mengirim event yang sama beberapa kali:
- kirim `event_id` yang sama 2x (atau lebih) → `received` naik, tapi `unique_processed` hanya naik sekali.

## Crash/Restart Tolerance
Karena dedup store berbasis SQLite file lokal, setelah container restart:
- event dengan `(topic, event_id)` yang sama tetap dianggap sudah pernah diproses.

## Ordering
Total ordering global tidak diwajibkan untuk aggregator ini.
- Service memakai satu consumer task, sehingga urutan pemrosesan mengikuti urutan enqueue pada queue (FIFO).
- Namun secara desain, untuk workload multi-topic, total ordering biasanya tidak dibutuhkan; yang penting adalah idempotency dan dedup.

## Performa Minimum
Target uji: >= 5.000 event dengan >= 20% duplikasi.
Karena endpoint `/publish` hanya enqueue, service tetap responsif saat menerima batch besar.

## Menjalankan (Local)
```bash
pip install -r requirements.txt
uvicorn src.main:app --host 0.0.0.0 --port 8080
```

## Menjalankan (Docker)
```bash
docker build -t uts-aggregator .
docker run -p 8080:8080 uts-aggregator
```

## Docker Compose (Bonus)
Compose menjalankan 2 service:
- `aggregator`: service utama FastAPI (port `8080`)
- `publisher`: simulator publisher yang mengirim `TOTAL_EVENTS` dengan duplikasi `DUP_RATE`

Jalankan:
```bash
docker compose up --build
```

Jika ingin compose berhenti otomatis ketika publisher selesai:
```bash
docker compose up --build --abort-on-container-exit --exit-code-from publisher
```

Verifikasi:
- Buka `http://localhost:8080/stats` setelah publisher selesai.
- Untuk uji toleransi restart: hentikan lalu jalankan lagi `docker compose up`.
  Dedup store berada di volume `aggregator-data`, sehingga event yang sama tidak diproses ulang.

## Tests
```bash
pytest -v
```

## Laporan & Video Demo
- Video Demo YouTube (wajib, publik, 5–8 menit): https://youtu.be/dShMcDzj_lE
