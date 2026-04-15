# Ollama HA Proxy

A fault-tolerant proxy layer for Ollama, LM Studio, and LiteLLM with an OpenAI-compatible API.  
Supports two operating modes depending on your network topology.

---

## Operating Modes

### Mode 1 — Proxy (classic)

The worker has a public IP or is reachable from the gateway's network.

```
Client → Gateway (public IP) → Worker (public IP) → LLM backend
                                     ↑ Redis
```

- Gateway accepts requests and creates jobs on the Worker
- Worker buffers tokens in Redis
- Gateway polls the Worker and streams tokens to the client
- Resilient to network interruptions between Gateway and Worker

### Mode 2 — Reverse (new)

The worker has no public IP, but the gateway does.

```
Client → Gateway (public IP) ← Worker (no public IP)
               ↑ long-poll /worker/poll
               ↑ POST /worker/jobs/{id}/chunk
```

- Worker polls the Gateway, picks up jobs, and pushes tokens back
- No Redis required — jobs are stored in Gateway memory
- Worker only needs outbound access to the Gateway
- Supported backends: **Ollama**, **LM Studio**, **LiteLLM**

---

## Project Structure

```
.
├── gateway/         # Frontend: OpenAI-compatible API
├── worker/          # Backend: inference + job management
├── compose.yaml     # Docker Compose profiles: worker, gateway, reverse-gateway, reverse-worker
├── .env.example     # All environment variables with descriptions
├── Makefile
└── README.md
```

---

## Quick Start

### Prerequisites

- Docker and Docker Compose
- An LLM backend: Ollama, LM Studio, or LiteLLM

### Proxy Mode (classic)

**Server running Worker + Redis:**
```bash
make worker-build
make worker-up
make worker-logs
```

**Server running Gateway:**
```bash
make gateway-build
BACKEND_PROXY_URL=http://192.168.1.218:5345 make gateway-up
make gateway-logs
```

**Local dev (all-in-one):**
```bash
make local-up
make local-down
```

### Reverse Mode (Worker behind NAT / no public IP)

**On the server with a public IP (Gateway):**
```bash
WORKER_TOKEN=my-secret docker compose --profile reverse-gateway up -d
```

**On the machine with the LLM but no public IP (Worker):**
```bash
GATEWAY_URL=http://my-public-server:18080 \
WORKER_TOKEN=my-secret \
BACKEND_TYPE=lm-studio \
BACKEND_BASE_URL=http://127.0.0.1:1234 \
docker compose --profile reverse-worker up -d
```

Copy `.env.example` to `.env` and fill in the values for your setup.

> When running LM Studio inside Docker, use `BACKEND_BASE_URL=http://host.docker.internal:1234` instead of `127.0.0.1`.

---

## Configuration

### Gateway

| Variable | Default | Description |
|---|---|---|
| `GATEWAY_MODE` | `proxy` | Operating mode: `proxy` or `reverse` |
| `PORT` | `8080` | Service port |
| `JOB_TIMEOUT_MS` | `1800000` | Total timeout per request (ms) |
| `OPENAI_API_KEY_REQUIRED` | `false` | Require API key from clients |
| `OPENAI_API_KEY` | — | API key to validate against client requests |
| `WORKER_TOKEN` | — | Shared secret for Worker auth (reverse mode only) |
| **proxy mode** | | |
| `BACKEND_PROXY_URL` | `http://localhost:5345` | Worker URL |
| `POLL_INTERVAL_MS` | `500` | Worker polling interval |
| `RETRY_BACKOFF_INIT_MS` | `1000` | Initial retry delay |
| `RETRY_BACKOFF_MAX_MS` | `30000` | Maximum retry delay |

### Worker

| Variable | Default | Description |
|---|---|---|
| `WORKER_MODE` | `server` | Operating mode: `server` (classic) or `reverse` |
| `WORKER_CONCURRENCY` | `10` / `4` | Max parallel inference requests |
| `PORT` | `5345` | Health/stats endpoint port |
| `BACKEND_TYPE` | `ollama` | Backend: `ollama` \| `lm-studio` \| `litellm` \| `openai` |
| `BACKEND_API_KEY` | — | API key for the backend (LM Studio / LiteLLM) |
| **server mode** | | |
| `REDIS_URL` | `redis://localhost:6379/0` | Redis URL |
| `OLLAMA_BASE_URL` | `http://127.0.0.1:11434` | LLM backend URL |
| **reverse mode** | | |
| `GATEWAY_URL` | `http://localhost:8080` | Public Gateway URL the Worker connects to |
| `WORKER_TOKEN` | — | Shared secret (must match Gateway) |
| `BACKEND_BASE_URL` | `http://127.0.0.1:11434` | LLM backend URL |

---

## API

### OpenAI-Compatible Endpoints (Gateway)

#### POST /v1/chat/completions

```bash
# Streaming
curl -N -X POST http://localhost:18080/v1/chat/completions \
  -H "Content-Type: application/json" \
  -d '{"model":"google/gemma-4-e4b","messages":[{"role":"user","content":"Hello"}],"stream":true}'

# Non-streaming
curl -X POST http://localhost:18080/v1/chat/completions \
  -H "Content-Type: application/json" \
  -d '{"model":"google/gemma-4-e4b","messages":[{"role":"user","content":"Hello"}],"stream":false}'
```

Supported parameters: `model`, `messages`, `stream`, `temperature`, `top_p`, `max_tokens`.

#### GET /v1/models

Returns a static model list.

#### GET /v1/stats

Backend load statistics.

```json
// proxy mode
{"active": 2, "queued": 1, "capacity": 3, "max_queue": 6}

// reverse mode
{"mode": "reverse", "active": 1, "pending": 0}
```

### Worker-Facing Endpoints (reverse mode only)

Used internally by the Worker. Requires `Authorization: Bearer <WORKER_TOKEN>`.

- `GET /worker/poll` — fetch the next job (long-poll, up to 30 s; returns 204 if no jobs)
- `POST /worker/jobs/{id}/chunk` — push a generated token/chunk back to the Gateway

### Job Management API (server mode only, Worker)

- `POST /jobs` — create a job
- `GET /jobs/{id}/events?from_seq=N` — get chunks starting from position N
- `GET /jobs/{id}/status` — job status
- `POST /jobs/{id}/cancel` — cancel a job
- `GET /stats` — worker statistics

---

## How Reverse Mode Works

1. Worker starts and begins polling `GET /worker/poll` on the Gateway
2. Client sends a request to the Gateway
3. Gateway places the job in an in-memory queue and waits for chunks
4. Worker receives the job via long-poll response
5. Worker calls the LLM backend (Ollama / LM Studio / LiteLLM) and streams the response
6. Each token is sent back via `POST /worker/jobs/{id}/chunk`
7. Gateway receives each chunk and immediately streams it to the client (SSE)
8. When generation finishes, the final chunk has `done: true`; Gateway sends `[DONE]`

---

## Concurrency and Rate Limiting (server mode)

`WORKER_CONCURRENCY=N` means:
- N simultaneous requests to the LLM (active)
- Up to N more requests waiting in queue
- Requests beyond 2N receive HTTP 429

| Model size | Recommended `WORKER_CONCURRENCY` |
|---|---|
| 7B | 4–6 |
| 13B–20B | 2–4 |
| 70B | 1–2 |
| 120B+ | 1 |

---

## Troubleshooting

**Gateway cannot reach Worker (proxy mode):**
```bash
curl http://worker-ip:5345/health
```

**Worker cannot reach LLM backend:**
```bash
curl http://backend-ip:11434/api/tags   # Ollama
curl http://backend-ip:1234/v1/models   # LM Studio
```

**Reverse mode: Worker cannot connect to Gateway:**
```bash
# Verify GATEWAY_URL and WORKER_TOKEN
curl http://gateway-ip:18080/health
```

**Requests rejected with 429 (server mode):**
- Increase `WORKER_CONCURRENCY` if VRAM allows
- Monitor load: `watch -n 1 'curl -s http://localhost:18080/v1/stats | python3 -m json.tool'`

**Redis errors (server mode):**
```bash
docker compose --profile worker exec redis redis-cli ping
```

---

## Security

**Client authentication:**
```bash
OPENAI_API_KEY_REQUIRED=true OPENAI_API_KEY=sk-secret ./gateway
# Client must pass: -H "Authorization: Bearer sk-secret"
```

**Worker authentication (reverse mode):**
```bash
WORKER_TOKEN=strong-random-secret  # same value on both gateway and worker
```

**TLS (production):** place nginx or Traefik in front of the Gateway with `proxy_buffering off` for correct SSE behaviour.
