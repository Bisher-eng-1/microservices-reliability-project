# Microservices Reliability Project

[![CI](https://github.com/Bisher-eng-1/microservices-reliability-project/actions/workflows/ci.yml/badge.svg)](https://github.com/Bisher-eng-1/microservices-reliability-project/actions/workflows/ci.yml)

Four Python HTTP services (`frontend-service`, `api-gateway`, `backend-worker`, `data-cache-store`) wired together over Docker Compose with Prometheus and cAdvisor.

All four services use only the Python standard library (`http.server`, `urllib.request`, `threading`, `collections.OrderedDict`) so concurrency limits, bounded retries, timeouts, LRU eviction, and circuit-breaker state transitions live in plain code (`services/common/`) rather than third-party wrappers.

## Running the Stack

```bash
docker compose up --build
```

On Windows Docker Desktop (where `cadvisor`'s Linux `/dev/kmsg` mount is unavailable), start the core stack and Prometheus directly:

```bash
docker compose up -d --build data-cache-store backend-worker api-gateway frontend-service prometheus
```

Exposed ports after startup:

| Service | Port | Purpose |
|---|---|---|
| `frontend-service` | `8080` | Web control panel (`/`), proxies `/api/*` to the gateway |
| `api-gateway` | `8000` | Aggregated health (`/api/status`), job/cache routing, circuit breakers, retry metrics |
| `backend-worker` | `8001` | `ThreadPoolExecutor` job queue with SHA-256 cache lookup |
| `data-cache-store` | `8002` | Thread-safe `OrderedDict` LRU cache with `time.monotonic()` TTL |
| `prometheus` | `9090` | Scrapes `/metrics` across all four services every `5s` |
| `cadvisor` | `8085` | Container CPU and memory stats (Linux hosts) |

## Live Verification Screenshots

![Microservices Control Panel UI](docs/images/control-panel.png)

![Prometheus targets and scraped metrics](docs/images/prometheus-metrics.png)

## Fault-Injection Walkthrough

Once the stack is healthy, you can observe job deduplication, bounded retries, degraded health status, and circuit breaking directly from the terminal (or from the UI at `http://localhost:8080`):

1. **Submit a job and verify the SHA-256 cache hit on repeat:**

```bash
curl -s -X POST http://localhost:8000/api/jobs \
  -H "Content-Type: application/json" \
  -d '{"payload":"reliability smoke check","simulate_delay":0.1}'
```

Poll the returned `poll_url` (`GET http://localhost:8000/api/jobs/<job_id>`). Submitting the exact same `payload` again returns `cache_hit: true` from `data-cache-store` without re-running the worker computation.

2. **Force a worker failure vs. tripping the gateway circuit breaker:**

```bash
# Returns 202 and marks the job FAILED inside backend-worker (HTTP 200 on poll, does not trip gateway breaker)
curl -s -X POST http://localhost:8000/api/jobs \
  -H "Content-Type: application/json" \
  -d '{"payload":"forced failure test","force_fail":true}'

# Stop backend-worker to force 5xx transport failures at api-gateway
docker compose stop backend-worker

# Hit /api/status three times to reach failure_threshold=3
for i in 1 2 3; do curl -i -s http://localhost:8000/api/status | head -n 1; done
```

Each failed `GET` retries transient errors up to `2` times with bounded Full Jitter backoff, increments `downstream_retries_total{target="backend-worker"}`, and records **one** circuit-breaker failure per logical request. After 3 failed calls, `GET http://localhost:8000/health` reports `downstream_circuits.backend-worker.state == "OPEN"`, and subsequent `POST /api/jobs` calls fail fast with `503`.

3. **Recover with single-probe `HALF_OPEN`:**

```bash
docker compose start backend-worker
sleep 9
curl -s http://localhost:8000/api/status
curl -s http://localhost:8000/health
```

After the `8.0s` cooldown, the next request enters `HALF_OPEN` under `_probe_in_flight` without retrying if the probe fails, while concurrent callers get `503` until that single probe succeeds and closes the circuit.

## Architecture & Reliability Mechanics

```mermaid
flowchart LR
    U["Client"] --> FE["frontend-service :8080"]
    FE -->|"X-Request-Id"| GW["api-gateway :8000"]
    GW -->|"ResilientHttpClient<br/>Retry (Full Jitter, GET/HEAD)<br/>CircuitBreaker (3 fails, 8s)"| WK["backend-worker :8001"]
    GW -->|"ResilientHttpClient<br/>Retry (Full Jitter, GET/HEAD)<br/>CircuitBreaker (3 fails, 8s)"| CS["data-cache-store :8002"]
    WK -->|"SHA-256 lookup / write"| CS
    PR["Prometheus :9090"] --> FE
    PR --> GW
    PR --> WK
    PR --> CS
    CA["cAdvisor :8085"] -.->|"container stats"| PR
```

```mermaid
stateDiagram-v2
    [*] --> CLOSED
    CLOSED --> OPEN: "5xx / transport error >= 3"
    OPEN --> HALF_OPEN: "cooldown >= 8s (1 probe, no retry)"
    HALF_OPEN --> CLOSED: "probe succeeds (2xx-4xx)"
    HALF_OPEN --> OPEN: "probe fails (5xx / transport)"
```

Key design details in `services/common/`:

- **Bounded retries with Full Jitter (`http_client.py`)**: only idempotent `GET`/`HEAD` requests retry transient `502`/`503`/`504`, `URLError`, and `TimeoutError` failures (default `max_retries=2`, `base=0.05s`, `cap=0.5s`, delay sampled uniformly in `[0, min(cap, base * 2^attempt)]`). `POST` mutations and `HALF_OPEN` recovery probes never retry.
- **One breaker outcome per logical request**: retries happen inside `ResilientHttpClient.request()` before updating `CircuitBreaker`, preventing a single transient blip from exhausting `failure_threshold=3`. Gateway retry counts expose `downstream_retries_total{target="..."}` on `/metrics` and `/health`.
- **4xx responses do not trip the breaker**: validation errors or `404` responses count as normal protocol outcomes; only `>= 500` or transport errors increment `failure_count`.
- **Thread-cap load shedding**: `BoundedThreadingHTTPServer` uses `threading.BoundedSemaphore(64)` before spawning handler threads and answers `503` when full.
- **Monotonic clocks & bounded memory**: breaker cooldowns and cache TTL expiration (`TTL <= 0` rejected with `400`) read `time.monotonic()`; `backend-worker` caps retained jobs at `MAX_RETAINED_JOBS` (`1000`) and `data-cache-store` caps entries at `MAX_CACHE_ENTRIES` (`10000`) via `OrderedDict` LRU eviction.

## Configuration

| Variable | Service | Default (Code / Compose) | Purpose |
|---|---|---|---|
| `DOWNSTREAM_TIMEOUT_SECONDS` | `api-gateway` | `3.0` | Timeout on gateway downstream calls |
| `GATEWAY_TIMEOUT_SECONDS` | `frontend-service` | `3.0` | Timeout on frontend proxy calls |
| `WORKER_CONCURRENCY` | `backend-worker` | `4` | `ThreadPoolExecutor` worker count |
| `MAX_RETAINED_JOBS` | `backend-worker` | `1000` | Max job records in `OrderedDict` |
| `JOB_CACHE_TTL_SECONDS` | `backend-worker` | `180` | TTL for cached SHA-256 job outputs |
| `DEFAULT_TTL_SECONDS` | `data-cache-store` | `120` (`180` in Compose) | Default cache TTL |
| `MAX_CACHE_ENTRIES` | `data-cache-store` | `10000` | LRU cache entry ceiling |

## Tests & Scope Notes

Run all `23` live-socket integration, metrics, and reliability tests locally (ephemeral ports via `tests/harness.py`):

```bash
pip install -r requirements.txt
pytest -v tests/
flake8 services tests --select=E9,F63,F7,F82 --show-source
```

`tests/test_integration.py` (5 tests), `tests/test_metrics.py` (4 tests), and `tests/test_reliability.py` (14 tests) cover end-to-end health aggregation, cache hits/TTL expiry, Prometheus `0.0.4` formatting, labeled `downstream_retries_total` metrics, bounded Full Jitter retries (GET vs POST vs `HALF_OPEN`), `CLOSED -> OPEN -> HALF_OPEN -> CLOSED` transitions, single-probe concurrency under `HALF_OPEN`, LRU eviction, and `503` load shedding past `64` concurrent connections.

`.github/workflows/ci.yml` runs `compileall`, `flake8`, `pytest`, all four Docker image builds, and a live `docker compose up -d --build` health check.

Job records and cached payloads live only in process memory (cleared on restart), the worker queue runs inside a single container rather than an external broker, and the `cadvisor` service targets Linux Docker hosts due to `/dev/kmsg` and `/sys` mounts. On Windows, `test_10_bounded_server_rejects_excess_concurrency` can intermittently raise `WinError 10053` when the server closes an unconsumed `503` socket; it passes consistently on Linux CI.
