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
- **decoupled consumer**: `QueuePoller` claims items in the D22 claim order
  (priority first, then FIFO — `priority DESC, updated_at ASC, item_id ASC`,
  degenerating to pure FIFO when every item carries the default priority 0)
  with a per-queue concurrency lease gate (`maxConcurrency = 2`) — every
  claimed item runs as a normal durable workflow (`work` → `report`),
  inheriting full step-journal durability;
- **queue controls (D22)**: per-item **priority** (`?priority=5` — a later
  enqueue claims ahead of the waiting FIFO line), per-queue **dispatch rate
  limiting** (`maxLaunchesPerSecond` on the `QueueSpec` — at most one launch
  per trailing one-second window), and **bounded-depth rejection**
  (`?maxDepth=3` — the enqueue past the cap returns the typed
  `EnqueueResult.Refused` over HTTP, nothing persisted); see
  [the Queue controls section](#queue-controls-priority-rate-limit-bounded-depth)
  below;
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

## Dependencies

This example targets released `io.github.suspendo-dev:suspendo-{core,postgres}:0.10.0`
from Maven Central — no bootstrap needed. To build against unreleased library
`main` instead, publish it into your local Maven repository — `mavenLocal()`
is already in this build — then run tasks here with `-PsuspendoVersion=<version>`
(the version `publishToMavenLocal` installed) — no `build.gradle.kts` edit needed:

```bash
git clone https://github.com/suspendo-dev/suspendo
cd suspendo
./gradlew publishToMavenLocal
```
Then, back in this example:

```bash
./gradlew <task> -PsuspendoVersion=<version>
```

## Try it in 3 minutes

```bash
./gradlew installDist                # host build: resolves Suspendo 0.10.0 from Maven Central
docker compose up -d --wait postgres # postgres (5432) — starts empty; --wait blocks until healthy
# Apply the schema from the suspendo-postgres jar: it ships the migrations as
# db/V*.sql classpath resources and never auto-applies them.
curl -fsSL -o /tmp/suspendo-postgres.jar \
  https://repo1.maven.org/maven2/io/github/suspendo-dev/suspendo-postgres/0.10.0/suspendo-postgres-0.10.0.jar
mkdir -p /tmp/suspendo-db && unzip -j -o /tmp/suspendo-postgres.jar 'db/V*.sql' -d /tmp/suspendo-db
for f in $(ls /tmp/suspendo-db/V*.sql | sort -V); do docker compose exec -T postgres psql -U suspendo -d suspendo < "$f"; done
docker compose up --build -d         # the app (8080)
docker compose logs -f app
```

`docker-compose.yml` keeps the job's simulated compute at 5 seconds
(`SUSPENDO_JOB_DELAY: 5s`), the item lease at 6 seconds
(`SUSPENDO_LEASE_DURATION: 6s`), and the D22 dispatch rate limit at one
launch per second (`SUSPENDO_MAX_LAUNCHES_PER_SECOND: 1`); the code defaults
are `5s`, `30s`, and unlimited.

Enqueue five jobs (each returns `202 Accepted` with its `itemId` and
deterministic workflow id):

```bash
for i in 1 2 3 4 5; do curl -X POST http://localhost:8080/jobs/job-$i; echo; done
# Accepted(itemId=1, workflow=queue:jobs:1) — job 'job-1' enqueued, watch the logs
# Accepted(itemId=2, workflow=queue:jobs:2) — job 'job-2' enqueued, watch the logs
# ...
```

The poller claims items in enqueue order (all priorities default to 0, so
this is pure FIFO); each runs `work` (5s of simulated compute) then `report`:

```
queue poller started — queue 'jobs' maxConcurrency 2, maxLaunchesPerSecond 1 (lease 6s, scan 1s)
job 'job-1' (queue:jobs:1): claimed — consumer workflow starts
job 'job-1' (queue:jobs:1): step 'work' started (5s of simulated compute)
job 'job-1' (queue:jobs:1): step 'work' finished
job 'job-1' (queue:jobs:1): step 'report' started (work result journaled)
job 'job-1' (queue:jobs:1): step 'report' finished — item completes
job 'job-2' (queue:jobs:2): claimed — consumer workflow starts
...
```

## The crash story — kill mid-job, restart, exact completion + FIFO drain

While a job is inside its `work` step, kill the app container with
`docker kill` — no graceful shutdown — then bring it back up while Postgres
stays running. A snapshot right before the kill (whichever job is mid-work
becomes the orphan; in this captured run it was `job-4`):

```bash
curl http://localhost:8080/jobs/job-1
# job=job-1 item=1 workflow=queue:jobs:1 queueStatus=COMPLETED steps: work=COMPLETED report=COMPLETED
curl http://localhost:8080/jobs/job-2
# job=job-2 item=2 workflow=queue:jobs:2 queueStatus=RUNNING steps: work=- report=-
docker kill $(docker ps -q --filter name=queue-worker-app)
docker compose up -d app
```

Completed jobs (`job-1`…`job-3`) stay completed. The killed process leaves
its mid-flight item `RUNNING` with a lease it will never release — the item
stays that way until the lease expires (`SUSPENDO_LEASE_DURATION`, 6s in
compose). The restarted poller first drains the still-`PENDING` jobs whose
leases block nothing (`job-5`), then re-adopts the expired-lease orphan and
replays its workflow: completed steps are skipped, the interrupted `work`
re-executes once, `report` finishes, and the item completes — exactly once:

```
20:20:47.991 INFO  queue-worker - job 'job-4' (queue:jobs:4): claimed — consumer workflow starts
20:20:48.013 INFO  queue-worker - job 'job-4' (queue:jobs:4): step 'work' started (5s of simulated compute)
# ← docker kill lands here — the process dies mid-work, no graceful shutdown
20:20:50.188 INFO  i.k.s.Application - queue poller started — queue 'jobs' maxConcurrency 2, maxLaunchesPerSecond 1 (lease 6s, scan 1s)
20:20:50.406 INFO  queue-worker - job 'job-5' (queue:jobs:5): claimed — consumer workflow starts
20:20:55.498 INFO  queue-worker - job 'job-5' (queue:jobs:5): step 'report' finished — item completes
20:20:55.533 INFO  queue-worker - job 'job-4' (queue:jobs:4): claimed — consumer workflow starts
20:20:55.572 INFO  queue-worker - job 'job-4' (queue:jobs:4): step 'work' started (5s of simulated compute)
20:21:00.573 INFO  queue-worker - job 'job-4' (queue:jobs:4): step 'work' finished
20:21:00.596 INFO  queue-worker - job 'job-4' (queue:jobs:4): step 'report' finished — item completes
```

The interrupted job never runs twice to completion — `GET /jobs/job-4` shows
one item, one workflow, `work=COMPLETED report=COMPLETED` — and the rest of
the batch drained in enqueue order.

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

## Queue controls: priority, rate limit, bounded depth

The D22 controls, demonstrated live on the `jobs` queue. The full semantics
live in the guide: [queues.md › Queue controls](https://suspendo-dev.github.io/suspendo-docs/queues/).

### Priority — a later enqueue jumps the FIFO line

Enqueue four jobs, wait until the first one is claimed, then enqueue `prio-vip`
with `priority = 5` (higher wins; equal priorities stay FIFO):

```bash
for j in prio-a prio-b prio-c prio-d; do curl -X POST http://localhost:8080/jobs/$j; echo; done
sleep 3
curl -X POST 'http://localhost:8080/jobs/prio-vip?priority=5'; echo
# Accepted(itemId=10, workflow=queue:jobs:10) — job 'prio-vip' enqueued, watch the logs
```

The claim order in the logs (claim + completion lines only) — `prio-vip`
(item 10, enqueued last) claims ahead of `prio-b`, `prio-c`, `prio-d`
(items 7–9, enqueued earlier):

```
20:23:45.463 INFO  queue-worker - job 'prio-a' (queue:jobs:6): claimed — consumer workflow starts
20:23:50.513 INFO  queue-worker - job 'prio-a' (queue:jobs:6): step 'report' finished — item completes
20:23:50.542 INFO  queue-worker - job 'prio-vip' (queue:jobs:10): claimed — consumer workflow starts
20:23:55.592 INFO  queue-worker - job 'prio-vip' (queue:jobs:10): step 'report' finished — item completes
20:23:55.617 INFO  queue-worker - job 'prio-b' (queue:jobs:7): claimed — consumer workflow starts
...
20:24:00.689 INFO  queue-worker - job 'prio-c' (queue:jobs:8): claimed — consumer workflow starts
...
20:24:05.764 INFO  queue-worker - job 'prio-d' (queue:jobs:9): claimed — consumer workflow starts
```

### Bounded depth — the enqueue past the cap is refused

`?maxDepth=` bounds the queue's `PENDING` depth. POST a burst past the cap —
enqueues are accepted while the depth gate sees room (the poller drains a
claim between requests), and once three items sit `PENDING` the next one
comes back as the typed `EnqueueResult.Refused` (HTTP `429`, nothing
persisted):

```bash
for j in cap-a cap-b cap-c cap-d cap-e; do curl -i -X POST "http://localhost:8080/jobs/$j?maxDepth=3"; echo; done
# HTTP/1.1 202 Accepted — Accepted(itemId=11, workflow=queue:jobs:11) — job 'cap-a' enqueued, watch the logs
# HTTP/1.1 202 Accepted — Accepted(itemId=12, workflow=queue:jobs:12) — job 'cap-b' enqueued, watch the logs
# HTTP/1.1 202 Accepted — Accepted(itemId=13, workflow=queue:jobs:13) — job 'cap-c' enqueued, watch the logs
# HTTP/1.1 202 Accepted — Accepted(itemId=14, workflow=queue:jobs:14) — job 'cap-d' enqueued, watch the logs
# HTTP/1.1 429 Too Many Requests — Refused(queueName=jobs, maxDepth=3, currentDepth=3) — enqueue refused: queue 'jobs' is at its bounded depth; no item was persisted
```

The refusal is also logged app-side:

```
20:24:18.101 WARN  i.k.s.Application - enqueue of job 'cap-e' refused — queue 'jobs' holds 3 PENDING items (maxDepth 3); no item persisted
```

A refused enqueue has no item, no workflow, nothing to await — `GET` on the
refused id answers `404`.

### Rate limit — throttled launch timestamps

`maxLaunchesPerSecond` on the consumer `QueueSpec` caps dispatch at one
launch per trailing one-second window, judged on the **database clock** (the
items' `claimed_at` column) inside the claim transaction — so the budget is
global across workers on one journal database and survives restarts. The
compose stack sets it to `1`. Fire a burst of six fast jobs
(`kind=fast` — 150ms of compute, short enough that the cap, not the compute,
is the pacer):

```bash
for i in 1 2 3 4 5 6; do curl -X POST "http://localhost:8080/jobs/fast-$i?kind=fast"; echo; done
```

Both concurrency slots sit free and each execution takes ~200ms end to end —
without the cap the burst would drain in about a second. With the cap, the
launch timestamps (claim lines only) pace themselves at one per
second-plus-scan:

```
20:24:47.292 INFO  queue-worker - job 'fast-1' (queue:jobs:15): claimed — consumer workflow starts
20:24:48.517 INFO  queue-worker - job 'fast-2' (queue:jobs:16): claimed — consumer workflow starts
20:24:49.746 INFO  queue-worker - job 'fast-3' (queue:jobs:17): claimed — consumer workflow starts
20:24:50.973 INFO  queue-worker - job 'fast-4' (queue:jobs:18): claimed — consumer workflow starts
20:24:52.205 INFO  queue-worker - job 'fast-5' (queue:jobs:19): claimed — consumer workflow starts
20:24:53.438 INFO  queue-worker - job 'fast-6' (queue:jobs:20): claimed — consumer workflow starts
```

## HTTP endpoints

| Method & Path | Purpose |
|---|---|
| `GET /health` | Liveness probe (`ok`) |
| `POST /jobs/{id}` | Enqueue a job (`202 Accepted`; re-POST → `200 Duplicate`). Producer knobs: `?kind=` goes into the payload (`kind=fast` runs short compute), `?priority=` sets the D22 dispatch priority (higher claims first), `?maxDepth=` bounds the queue's PENDING depth (enqueue past the cap → `429` with the typed `EnqueueResult.Refused`, nothing persisted) |
| `GET /jobs/{id}` | Queue item status + the consumer workflow's journaled steps (`404` before the first POST — also the answer for a refused enqueue) |

## Configuration

| Env var | Default | Compose | Meaning |
|---|---|---|---|
| `SUSPENDO_DB_URL` | `jdbc:postgresql://localhost:5432/suspendo` | `jdbc:postgresql://postgres:5432/suspendo` | Postgres JDBC URL |
| `SUSPENDO_DB_USER` / `SUSPENDO_DB_PASSWORD` | `suspendo` / `suspendo` | `suspendo` / `suspendo` | database credentials |
| `SUSPENDO_JOB_DELAY` | `5s` | `5s` | simulated compute inside the `work` step — the kill window |
| `SUSPENDO_FAST_JOB_DELAY` | `150ms` | `150ms` | simulated compute for `kind=fast` jobs — short executions make the dispatch rate cap the visible pacer |
| `SUSPENDO_POLL_INTERVAL` | `1s` | `1s` | `QueuePoller` scan interval |
| `SUSPENDO_LEASE_DURATION` | `30s` | `6s` | claimed-item lease; re-adoption waits for expiry (D5/D18). Keep it longer than `SUSPENDO_JOB_DELAY` |
| `SUSPENDO_MAX_CONCURRENCY` | `2` | `2` | per-queue cap on concurrently `RUNNING` items (the D18 lease gate) |
| `SUSPENDO_MAX_LAUNCHES_PER_SECOND` | unlimited | `1` | D22 dispatch rate limit: at most one claim per trailing one-second window on the database clock |
| `PORT` | `8080` | `8080` | HTTP port |

## How the schema gets applied

The library never auto-migrates: the `suspendo-postgres` jar ships the schema as
versioned SQL migrations (`db/V1__create_step_journal.sql` and onward — steps,
leases, timers, side effects, schedules, signals, queue items, the failure
policy, update replies, retention indexes, workflow events, run fence, and the
D22 queue controls) as classpath resources, and the consumer applies them. The
smoke tests enumerate the resolved jar's `db/V*.sql` entries and apply them in
version order on the Testcontainers database — the same jar provides the code
under test and the schema, so the two cannot drift; a jar that adds further
migrations is picked up automatically.
Running against your own Postgres? Apply the same `db/V*.sql` files in version
order — the commands in "Try it in 3 minutes" do exactly that. The module README
lists every migration and what it adds:
[suspendo-postgres](https://github.com/suspendo-dev/suspendo/blob/main/suspendo-postgres/README.md).

## Smoke test

```bash
./gradlew build
```

Compiles the example and runs the Kotest + Testcontainers tests against
`postgres:17-alpine` with the `suspendo-postgres` jar's `db/V*.sql` migrations:

1. **Enqueue → consume end-to-end** (`JobQueueSmokeTest`): three items drain
   FIFO as durable workflows under their deterministic ids, both steps
   journaled `COMPLETED`.
2. **Kill mid-item → restart → exactly once**: worker 1 is cancelled inside
   `work` (the item stays leased `RUNNING`); a fresh worker 2 (new
   `WorkerId`) re-adopts it after lease expiry, replays the interrupted step
   exactly once more, and completes the single item; the completed item is
   never claimed again.
3. **Deduplication**: re-enqueueing the same deduplication key returns the
   same item (`Duplicate`) before and after completion — the queue holds one
   row, one workflow.
4. **Queue controls** (`QueueControlsTest`): a `priority = 5` item enqueued
   last claims first (then FIFO); an enqueue past `maxDepth` returns
   `EnqueueResult.Refused` with nothing persisted; `maxLaunchesPerSecond = 1`
   admits exactly one launch per trailing second (immediate re-scan refused,
   next launch ≥1s later on the persisted `claimed_at` instants).
