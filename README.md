# RailOS

Real-time train tracking built as a set of event-driven microservices on Redis Streams.

![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-0.115-009688?logo=fastapi&logoColor=white)
![Redis](https://img.shields.io/badge/Redis_Streams-7-DC382D?logo=redis&logoColor=white)
![Docker](https://img.shields.io/badge/Docker_Compose-ready-2496ED?logo=docker&logoColor=white)
![Leaflet](https://img.shields.io/badge/Leaflet-1.9-199900?logo=leaflet&logoColor=white)

A simulator streams GPS positions for a fleet of trains into Redis Streams. An ETA
service adds arrival estimates and delay status, a gateway pushes every update to a
live Leaflet map over WebSockets, and a history service saves the same events to
SQLite so they can be queried later.

Everything runs with `docker compose up --build`.

## Features

- Four Python services that only talk to each other through Redis Streams, with no direct calls between services and no shared database
- Consumer groups with explicit acks (`XADD`, `XREADGROUP`, `XACK`), so each service reads at its own pace and picks up where it left off after a restart
- The ETA layer scales horizontally with `docker compose up --scale eta-service=3` and no code changes
- A WebSocket gateway broadcasts each update to every connected browser and sends the current state to anyone who connects mid-stream

## Architecture

```mermaid
flowchart LR
    S["simulator<br/>5 trains · 3 routes"]

    subgraph Redis["Redis Streams"]
        P[("train:positions")]
        E[("train:eta")]
    end

    C["eta-service<br/>group: eta-workers"]
    G["gateway :8000<br/>group: gateway-workers"]
    H["history-service :8001<br/>group: history-workers"]
    DB[("SQLite")]
    B["Browser<br/>Leaflet map"]

    S -- XADD --> P
    P -- XREADGROUP --> C
    C -- XADD --> E
    E -- XREADGROUP --> G
    E -- XREADGROUP --> H
    H --> DB
    G -- WebSocket push --> B
    G -- "REST /api/trains" --> B
    H -- "REST /history, /stats" --> B
```

### Why Redis Streams and not Pub/Sub

With Redis Pub/Sub, a subscriber that's offline when a message is published never
gets it. Streams keep a log, and each consumer group tracks its own read position
and its own list of unacknowledged messages. In this project that means:

- `gateway` and `history-service` each have their own group on `train:eta`, so both get every event.
- Scaled `eta-service` replicas share one group (`eta-workers`), and Redis hands each entry to only one of them.
- If `history-service` goes down, it continues from its last delivered ID when it comes back, with no gap in the database (see [Restarting a consumer](#restarting-a-consumer)).

## Services

| Service | What it does | Reads | Writes | Port |
|---|---|---|---|---|
| [`simulator`](services/simulator) | Moves 5 trains along 3 US routes (Northeast Corridor, Capitol Limited, Pacific Surfliner) and sends a GPS ping every 1.5 s. Random signal holds add delays. | | `train:positions` | |
| [`eta-service`](services/eta-service) | Estimates minutes to the next stop and labels each train `ON_TIME`, `MINOR_DELAY` or `SEVERE_DELAY` | `train:positions` | `train:eta` | |
| [`gateway`](services/gateway) | Keeps the latest state of each train in memory, broadcasts over WebSocket, serves the map UI and a REST snapshot | `train:eta` | WebSocket, REST | 8000 |
| [`history-service`](services/history-service) | Saves every event to its own SQLite database and serves history and delay stats | `train:eta` | REST | 8001 |
| `redis` | Message broker (Redis 7) | | | 6379 |

### Event format

Each message on `train:eta` looks like this:

```json
{
  "train_id": "101A",
  "route_id": "NEC-101",
  "route_name": "Northeast Corridor Express",
  "lat": 41.5123,
  "lon": -72.3311,
  "status": "EN_ROUTE",
  "last_stop": "Providence",
  "next_stop": "New Haven",
  "leg_progress": 0.4127,
  "delay_min": 3.2,
  "speed_kmh": 110.0,
  "ts": "2026-08-24T20:57:03.412345+00:00",
  "eta_min": 38.5,
  "delay_status": "MINOR_DELAY"
}
```

The simulator produces everything except `eta_min` and `delay_status`, which `eta-service` adds.

## Getting started

You need Docker with Docker Compose v2.

```bash
git clone https://github.com/arushi18p/RailOS.git
cd RailOS
docker compose up --build
```

Then open http://localhost:8000. Trains start moving on the map within a few seconds,
and the side panel shows each train's next stop, ETA and delay status.

## API

| Method | Endpoint | Service | Description |
|---|---|---|---|
| `GET` | `/` | gateway | Live map |
| `WS` | `/ws` | gateway | Sends a `snapshot` message on connect, then a `train_update` for each event |
| `GET` | `/api/trains` | gateway | Latest state of every train |
| `GET` | `/health` | gateway | Status, number of connected clients, number of known trains |
| `GET` | `/history/{train_id}?limit=100` | history-service | Recent events for one train |
| `GET` | `/stats/delays` | history-service | Event counts by route and delay status |
| `GET` | `/health` | history-service | Status |

```bash
curl localhost:8000/health
curl localhost:8000/api/trains
curl "localhost:8001/history/101A?limit=5"
curl localhost:8001/stats/delays
```

Both FastAPI services also have auto-generated docs at `/docs`
([gateway](http://localhost:8000/docs), [history](http://localhost:8001/docs)).

## Restarting a consumer

```bash
docker compose stop history-service     # the map keeps updating
sleep 20
docker compose start history-service    # catches up from its last delivered ID
curl "localhost:8001/history/101A?limit=20"
```

The history has no gap for the 20 seconds the service was down, because the events
stayed in `train:eta` until the `history-workers` group read them.

## Scaling the ETA service

```bash
docker compose up --build --scale eta-service=3
```

Each replica joins the `eta-workers` group using its container hostname as its
consumer name, and Redis gives each position event to one replica. You can see the
work split across `eta-service-1` to `eta-service-3` in the logs.

## Running without Docker

Each service is a standalone Python 3.11 app configured with environment variables.
Start Redis locally (`redis-server`), then run each line in its own terminal from the
repo root:

```bash
pip install -r services/simulator/requirements.txt       && python services/simulator/app/main.py
pip install -r services/eta-service/requirements.txt     && python services/eta-service/app/main.py
pip install -r services/gateway/requirements.txt         && (cd services/gateway/app && uvicorn main:app --port 8000)
pip install -r services/history-service/requirements.txt && (cd services/history-service/app && DB_PATH=./data/history.db uvicorn main:app --port 8001)
```

| Variable | Default | Used by |
|---|---|---|
| `REDIS_URL` | `redis://localhost:6379/0` | all |
| `TICK_SECONDS` | `1.5` | simulator |
| `STREAM_MAXLEN` | `5000` | simulator, eta-service |
| `DB_PATH` | `/data/history.db` | history-service |

## Design notes

- Services only share stream names and the JSON event format, so any one of them can be swapped out. For example, the simulator could be replaced with a real GTFS-realtime feed without changing anything downstream.
- Consumers only `XACK` an entry after they've published or saved it. If processing fails, the entry stays pending instead of being lost.
- Only `history-service` touches SQLite, and only through its own API, so it could move to Postgres or TimescaleDB without affecting the other services.
- Streams are capped with `XADD ... MAXLEN ~5000` to keep Redis memory flat. At about 3 events per second, that gives a consumer roughly 25 minutes to catch up.
- Only the gateway and the read-only history API are exposed, so auth, rate limiting and load balancing would go on the gateway.

## Limitations and next steps

- ETA is approximate. `eta-service` doesn't have route geometry, so it estimates the remaining distance from leg progress and a fixed 120 km average leg length. Real distances from GTFS static data would fix this.
- Failed messages stay pending but are never retried. This needs an `XAUTOCLAIM` loop and a dead-letter stream.
- Redis runs without persistence, so restarting the Redis container clears the streams.
- Gateway state lives in memory, so running several gateway replicas would split the stream between them.

## Roadmap

- [ ] Unit tests for the ETA and delay logic, plus an end-to-end test with `testcontainers`
- [ ] GitHub Actions to lint, test and build each image
- [ ] `XAUTOCLAIM` retries, a dead-letter stream and Redis AOF persistence
- [ ] Prometheus metrics, a Grafana dashboard and OpenTelemetry tracing
- [ ] Live GTFS-realtime data in place of the simulator
- [ ] Helm chart on `k3d` with a HorizontalPodAutoscaler on `eta-service`
- [ ] Auth and rate limiting on the gateway

## Project layout

```
RailOS/
├── docker-compose.yml
└── services/
    ├── simulator/          # simulated GPS feed -> train:positions
    │   └── app/routes.py   # route and stop definitions
    ├── eta-service/        # ETA + delay classification -> train:eta
    ├── gateway/            # WebSocket fan-out, REST, map UI
    │   └── app/static/     # Leaflet frontend
    └── history-service/    # SQLite store + history/stats API
```

## Tech stack

Python 3.11, FastAPI, Uvicorn, redis-py (asyncio), Redis 7 Streams, SQLite, Leaflet.js, WebSockets, Docker Compose
