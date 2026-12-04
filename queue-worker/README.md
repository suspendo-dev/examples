# Queue Worker — durable queues with a concurrency gate

> *Five jobs enqueued, the worker killed mid-job, restarted — the interrupted job finished exactly once and the rest drained in order.*

A job queue with an HTTP producer and an embedded durable consumer —
`POST /jobs/{id}` enqueues a payload via `Suspendo.enqueue` (the path id
doubles as the deduplication key), and a `QueueSpec("jobs", maxConcurrency = 2)`
registered on a `QueuePoller` drains the queue in the background, executing
every claimed item as a durable workflow under `queue:jobs:<itemId>` — in one
small Ktor 3 app backed by PostgreSQL, using only public
[Suspendo](https://github.com/suspendo-dev/suspendo) APIs: `Suspendo.enqueue`,
`QueueSpec`, `QueuePoller`, `WorkflowContext.step`, `PostgresJournal`.

What this example demonstrates:

- **durable queues (D18)**: `Suspendo.enqueue` persists a `PENDING` row in
  `suspendo_queue_items` and returns immediately — the producer never executes
  work inline and never blocks on queue depth (backpressure is enforced at
  dispatch);
- **decoupled consumer**: `QueuePoller` claims items in FIFO order
  (`item_id ASC`) with a per-queue concurrency lease gate
  (`maxConcurrency = 2`) — every claimed item runs as a normal durable
  workflow (`work` → `report`), inheriting full step-journal durability;
- **exactly-once completion under crash**: kill the worker mid-job — the
  item stays `RUNNING` with a lease; after restart the poller re-adopts the
  expired-lease item, the journal replays it (the interrupted step
  re-executes, completed steps are skipped), and the item completes exactly
  once; the remaining items drain in enqueue order;
- **producer deduplication**: re-POSTing the same job id returns the existing
  item (`EnqueueResult.Duplicate`) — no second row, no second workflow, even
  after the item has completed.

Stack: Kotlin 2.4.21, Ktor 3.6.2, Kotest 6.2.7, Testcontainers. A standalone
Gradle project — no shared build with other examples.

## Requirements

- JDK 21
- Docker (for Postgres and the app container)
- **Maven Local bootstrap (required)** — durable queues are unreleased: this
  example pins `io.github.suspendo-dev:suspendo-*:0.5.0-SNAPSHOT`, which
  exists in no remote repository. Publish the library `main` into your local
  Maven repository once (`mavenLocal()` is already in this build):

```bash
git clone https://github.com/suspendo-dev/suspendo
cd suspendo
./gradlew publishToMavenLocal
```

## Try it in 3 minutes

```bash
./gradlew installDist                # host build: resolves suspendo-* 0.5.0-SNAPSHOT from Maven Local
docker compose up --build -d         # postgres (5432) + the app (8080)
docker compose logs -f app
```

`docker-compose.yml` keeps the job's simulated compute at 5 seconds
(`SUSPENDO_JOB_DELAY: 5s`) and the item lease at 6 seconds
(`SUSPENDO_LEASE_DURATION: 6s`); the code defaults are `5s` and `30s`.

Enqueue five jobs (each returns `202 Accepted` with its `itemId` and
deterministic workflow id):

```bash
for i in 1 2 3 4 5; do curl -X POST http://localhost:8080/jobs/job-$i; echo; done
# Accepted(itemId=1, workflow=queue:jobs:1) — job 'job-1' enqueued, watch the logs
# Accepted(itemId=2, workflow=queue:jobs:2) — job 'job-2' enqueued, watch the logs
# ...
```

The poller claims items in FIFO order; each runs `work` (5s of simulated
compute) then `report`:

```
queue poller started — queue 'jobs' maxConcurrency 2 (lease 6s, scan 1s)
job 'job-1' (queue:jobs:1): claimed — consumer workflow starts
job 'job-1' (queue:jobs:1): step 'work' started (5s of simulated compute)
job 'job-1' (queue:jobs:1): step 'work' finished
job 'job-1' (queue:jobs:1): step 'report' started (work result journaled)
job 'job-1' (queue:jobs:1): step 'report' finished — item completes
job 'job-2' (queue:jobs:2): claimed — consumer workflow starts
...
```

## The crash story — kill mid-job, restart, exact completion + FIFO drain

While `job-2` is inside its `work` step, kill the app container with
`docker kill` — no graceful shutdown — then bring it back up while Postgres
stays running:

```bash
docker kill $(docker ps -q --filter name=queue-worker-app)
docker compose up -d app
curl http://localhost:8080/jobs/job-1
# job=job-1 item=1 workflow=queue:jobs:1 queueStatus=COMPLETED steps: work=COMPLETED report=COMPLETED
curl http://localhost:8080/jobs/job-2
# job=job-2 item=2 workflow=queue:jobs:2 queueStatus=RUNNING steps: work=- report=-
```

`job-1` completed before the kill and stays completed. `job-2` was claimed
and is `RUNNING` with a lease that the killed process will never release —
it stays that way until the lease expires (`SUSPENDO_LEASE_DURATION`, 6s in
compose). The restarted poller then re-adopts the expired-lease item and
replays the workflow: completed steps are skipped, the interrupted `work`
re-executes, `report` finishes, and the item completes — exactly once:

```
job 'job-2' (queue:jobs:2): claimed — consumer workflow starts
job 'job-2' (queue:jobs:2): step 'work' started (5s of simulated compute)
job 'job-2' (queue:jobs:2): step 'work' finished
job 'job-2' (queue:jobs:2): step 'report' started (work result journaled)
job 'job-2' (queue:jobs:2): step 'report' finished — item completes
job 'job-3' (queue:jobs:3): claimed — consumer workflow starts
...
job 'job-5' (queue:jobs:5): step 'report' finished — item completes
```

The interrupted job never runs twice to completion, and `job-3`…`job-5` drain
in enqueue order (FIFO, `item_id ASC`).

## The dedup story — re-POST the same id, no second workflow

The path id is passed as `Suspendo.enqueue`'s `deduplicationKey`; a partial
unique index on `(queue_name, deduplication_key)` makes the insert idempotent
across every item status:

```bash
curl -X POST http://localhost:8080/jobs/job-3
# HTTP/1.1 200 OK
# Duplicate(itemId=3, workflow=queue:jobs:3) — job 'job-3' was already enqueued; no second item was inserted
```

One row for `job-3` exists — the original — whether it is still `PENDING`,
mid-flight `RUNNING`, or already `COMPLETED`. `GET /jobs/job-3` shows the
same `itemId` 3 and its one workflow's journal state.

## HTTP endpoints

| Method & Path | Purpose |
|---|---|
| `GET /health` | Liveness probe (`ok`) |
| `POST /jobs/{id}` | Enqueue a job (`202 Accepted`; re-POST → `200 Duplicate`); optional `?kind=` goes into the payload |
| `GET /jobs/{id}` | Queue item status + the consumer workflow's journaled steps (`404` before the first POST) |

## Configuration

| Env var | Default | Compose | Meaning |
|---|---|---|---|
| `SUSPENDO_DB_URL` | `jdbc:postgresql://localhost:5432/suspendo` | `jdbc:postgresql://postgres:5432/suspendo` | Postgres JDBC URL |
| `SUSPENDO_DB_USER` / `SUSPENDO_DB_PASSWORD` | `suspendo` / `suspendo` | `suspendo` / `suspendo` | database credentials |
| `SUSPENDO_JOB_DELAY` | `5s` | `5s` | simulated compute inside the `work` step — the kill window |
| `SUSPENDO_POLL_INTERVAL` | `1s` | `1s` | `QueuePoller` scan interval |
| `SUSPENDO_LEASE_DURATION` | `30s` | `6s` | claimed-item lease; re-adoption waits for expiry (D5/D18). Keep it longer than `SUSPENDO_JOB_DELAY` |
| `SUSPENDO_MAX_CONCURRENCY` | `2` | `2` | per-queue cap on concurrently `RUNNING` items (the D18 lease gate) |
| `PORT` | `8080` | `8080` | HTTP port |

## How the schema gets applied

The library never auto-migrates. `db/init.sql` is mounted into Postgres's
`/docker-entrypoint-initdb.d/` and applied on first database creation; it
contains the verbatim library DDL resources from `suspendo-postgres`
(`V1__create_step_journal.sql`, `V2__create_side_effect_journal.sql`,
`V3__create_schedules.sql`, `V4__create_signals.sql`,
`V5__create_queue_items.sql`, `V6__queue_item_failure_policy.sql`, and
`V7__update_replies.sql`). Running against your own Postgres? Apply those
seven scripts in order first.

## Smoke test

```bash
./gradlew build
```

Compiles the example and runs the Kotest + Testcontainers smoke tests against
`postgres:17-alpine` with `db/init.sql`:

1. **Enqueue → consume end-to-end**: three items drain FIFO as durable
   workflows under their deterministic ids, both steps journaled `COMPLETED`.
2. **Kill mid-item → restart → exactly once**: worker 1 is cancelled inside
   `work` (the item stays leased `RUNNING`); a fresh worker 2 (new
   `WorkerId`) re-adopts it after lease expiry, replays the interrupted step
   exactly once more, and completes the single item; the completed item is
   never claimed again.
3. **Deduplication**: re-enqueueing the same deduplication key returns the
   same item (`Duplicate`) before and after completion — the queue holds one
   row, one workflow.
