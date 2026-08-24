# Distributed File Storage System

A decentralized, Python-based file storage system that splits large files into chunks, replicates them across multiple peer nodes, and reassembles them on download — coordinated by a single central metadata server over WebSockets.

**Live server:** https://smart-distributed-file-storage-system.onrender.com

---

## Table of Contents

- [How It Works](#how-it-works)
- [Features](#features)
- [Tech Stack](#tech-stack)
- [Quick Start](#quick-start)
- [Client Usage](#client-usage)
- [Server API Reference](#server-api-reference)
- [Configuration](#configuration)
- [Deployment](#deployment)
- [Testing](#testing)
- [Project Structure](#project-structure)

---

## How It Works

The system has three roles:

```
                    ┌─────────────────────────┐
                    │     Central Server      │
                    │   (FastAPI + WebSockets)│
                    │  - Tracks live nodes    │
                    │  - Maps files → chunks  │
                    │  - Assigns replicas     │
                    │  - Relay fallback API   │
                    └───────────┬─────────────┘
                                │ WebSocket (/ws)
              ┌─────────────────┼─────────────────┐
              ▼                 ▼                 ▼
        ┌──────────┐      ┌──────────┐      ┌──────────┐
        │  Node 1  │◄────►│  Node 2  │◄────►│  Node 3  │
        │ storage/ │ P2P  │ storage/ │ P2P  │ storage/ │
        │  node1   │ TCP  │  node2   │ TCP  │  node3   │
        └──────────┘      └──────────┘      └──────────┘
```

1. **Register** — Each client connects to the central server via WebSocket and registers itself with a persistent ID and its local TCP port.
2. **Heartbeats** — Clients ping the server periodically. A background monitor prunes dead nodes every 5 seconds.
3. **Upload** — A file is split into **1 MB chunks**. The server assigns each chunk to **2 replica nodes** from the currently online peers.
4. **Transfer** — Chunks are sent directly peer-to-peer over raw TCP. If direct connections fail (NAT/firewalls/different networks), chunks are transparently routed through the server's HTTP relay endpoints instead.
5. **Download** — The server returns the chunk map; the client fetches all chunks **in parallel threads**, verifies completeness, and rebuilds the original file locally.
6. **Fault tolerance** — If a replica node goes offline before download, remaining online replicas serve the chunk automatically.

### Upload flow

```
upload report.pdf
  → split into N × 1MB chunks
  → UPLOAD_REQUEST to hub → receive {chunk_id → [node, backup_node]}
  → send each chunk to both assigned peers via TCP
       └─ (fallback: POST /relay/store through the hub)
```

### Download flow

```
download report.pdf
  → DOWNLOAD_REQUEST to hub → receive full chunk location map
  → fetch all chunks concurrently (P2P first, relay fallback)
  → stitch chunks back into report.pdf on local disk
```

---

## Features

| Feature | Description |
|---|---|
| Chunked storage | Files split into 1 MB fragments |
| Replication | Every chunk stored on 2 nodes (configurable via `REPLICATION_FACTOR`) |
| Parallel downloads | Concurrent thread pool streams chunks from multiple nodes at once |
| Heartbeat liveness | Dead nodes detected and removed within ~5 seconds |
| Automatic re-routing | Downloads skip offline nodes and use surviving replicas |
| Relay fallback | NAT-blocked peers fall back to server-mediated chunk transfer |
| Resumable downloads | Interrupted downloads can resume without restarting |
| Persistent metadata | SQLite by default; switches to PostgreSQL via `DATABASE_URL` |
| Duplicate handling | Re-uploads of the same filename get version counters appended |

---

## Tech Stack

| Layer | Technology |
|---|---|
| Server | Python, FastAPI, Uvicorn |
| Real-time transport | WebSockets (`websockets`, `websocket-client`) |
| Peer transfers | Raw TCP sockets |
| Database | SQLAlchemy 2.x — SQLite (default) / PostgreSQL |
| Concurrency | Python threading (heartbeats, parallel chunk fetching) |

---

## Quick Start

### Prerequisites

- Python 3.10+
- At least 2 terminals (3+ recommended to see replication in action)

### 1. Install dependencies

```bash
pip install -r requirements.txt
```

### 2. Start the central server

```bash
python server/main.py
```

The server listens on port `10000` by default (override with the `PORT` env var).

### 3. Start client nodes (one per terminal)

```bash
python client/cli.py --storage storage/node1   # Terminal 1
python client/cli.py --storage storage/node2   # Terminal 2
python client/cli.py --storage storage/node3   # Terminal 3
```

Use different storage directories so nodes don't share data.

> By default, clients connect to the hosted Render server. To run fully locally, point them at your own machine:
>
> ```bash
> python client/cli.py --ip localhost
> ```

---

## Client Usage

Inside any running client:

| Command | Description |
|---|---|
| `register` | Join this node to the network (required before upload/download) |
| `upload <file_path>` | Split and distribute a local file across peers |
| `download <file_name>` | Fetch and rebuild a file from the distributed chunks |
| `delete <file_name>` | Permanently remove a file you uploaded (all replicas wiped) |
| `list_files` | List every file indexed in the central hub |
| `status` | Show node diagnostics: ID, port, disk usage, hub connectivity |
| `quit` | Disconnect gracefully |

### CLI flags

| Flag | Default | Description |
|---|---|---|
| `--storage <dir>` | `storage/default` | Local directory for chunk data |
| `--ip <host>` | Render cloud URL | Central metadata hub address |
| `--quiet` | off | Disable verbose architectural trace logs |

### Example session

```text
[DFS] ❯ register
[DFS] ❯ upload ./docs/report.pdf
[DFS] ❯ list_files
[DFS] ❯ download report.pdf
[DFS] ❯ status
```

---

## Server API Reference

### WebSocket endpoint — `/ws`

All client/hub communication uses JSON messages:

| Message type | Direction | Purpose |
|---|---|---|
| `REGISTER` | client → server | Announce node with `client_id`, IP, TCP port |
| `HEARTBEAT` | client → server | Liveness ping |
| `UPLOAD_REQUEST` | client → server | Request chunk IDs + replica assignments |
| `DOWNLOAD_REQUEST` | client → server | Request the chunk location map for a file |
| `DELETE_REQUEST` | client → server | Remove a file and all replica locations |
| `LIST_FILES` | client → server | Get the global file index |

### HTTP relay endpoints (fallback transport)

| Method | Endpoint | Purpose |
|---|---|---|
| `GET` | `/health` | Server status, connected clients, indexed files |
| `POST` | `/relay/store` | Store a base64-encoded chunk `{chunk_id, data}` |
| `GET` | `/relay/get/{chunk_id}` | Fetch a chunk as base64 |
| `DELETE` | `/relay/delete/{chunk_id}` | Delete a relayed chunk |

---

## Configuration

| Setting | Where | Default |
|---|---|---|
| Server port | `PORT` env var | `10000` |
| Database URL | `DATABASE_URL` env var | `sqlite:///metadata.db` |
| Chunk size | `CHUNK_SIZE` in `client/core.py` | 1 MB |
| Replication factor | `REPLICATION_FACTOR` in `server/metadata_manager.py` | 2 |
| Dead-node sweep interval | `monitor_dead_clients()` in `server/main.py` | 5 s |

---

## Deployment

The repository deploys to [Render](https://render.com) as-is:

1. Push this repo to GitHub and create a new **Web Service** on Render.
2. Set the build/start commands:
   - **Build Command:** `pip install -r requirements.txt`
   - **Start Command:** `python server/main.py`
3. Render injects `PORT` automatically — no config needed.

Clients connect out of the box:

```bash
python client/cli.py    # defaults to smart-distributed-file-storage-system.onrender.com
```

### Persistence notes

- Metadata falls back to SQLite (`metadata.db`) which is ephemeral on free hosting — attach a **Render PostgreSQL** instance and set `DATABASE_URL` to make file metadata survive restarts.
- Relay-stored chunks are also ephemeral on free tiers; they only matter while peers are unreachable via direct TCP.

---

## Testing

An end-to-end system test simulates multi-node upload/download/failure scenarios:

```bash
python test_system.py
```

---

## Project Structure

```
├── server/
│   ├── main.py               # FastAPI app: WebSocket hub + relay HTTP API
│   ├── client_manager.py     # Live node registry + heartbeat tracking
│   ├── metadata_manager.py   # File/chunk indexing + replica assignment logic
│   └── db.py                 # SQLAlchemy models & engine (SQLite/Postgres)
├── client/
│   ├── cli.py                # Interactive terminal REPL
│   ├── core.py               # Chunking, P2P transfers, downloads, heartbeats
│   ├── chunk_handler.py      # Chunk read/write helpers
│   └── logger.py             # Verbose trace logging (ANSI colored)
├── shared/
│   └── protocol.py           # Shared message constants between client/server
├── storage/                  # Per-node chunk storage directories
├── requirements.txt
├── Procfile                  # Render start command
└── test_system.py            # End-to-end system test
```

---

## Limitations

- Single-server architecture — the hub is a single point of failure.
- In-memory client registry means registered nodes must re-register after a server restart (file metadata persists if an external DB is attached).
- No encryption or authentication on chunk transfers — intended for LAN/demo use.
