# Approval Gate — human-in-the-loop via signals

> *The workflow waited for a human, crashed, and still remembered it was waiting.*

An order workflow with a durable human approval gate —
`fetch → charge → awaitSignalOrNull<Boolean>("approved", deadline) → approved ? notify : notifyRejection` —
in one small Ktor 3 app backed by PostgreSQL, using only public
[Suspendo](https://github.com/suspendo-dev/suspendo) APIs: `Suspendo.workflow`,
`WorkflowContext.step`, `WorkflowContext.awaitSignalOrNull`, `Suspendo.sendSignal`,
`SignalPoller`, `PostgresJournal`, and the `Suspendo` Ktor plugin.

What this example demonstrates:

- **yield-model signals (D17)**: `awaitSignalOrNull<Boolean>("approved", deadline)`
  persists a `WAITING` row in `suspendo_signal_waits` and ends the invocation
  with zero parked coroutines;
- **crash-safe human-in-the-loop**: kill the container while the order waits
  for approval, restart — the wait is still `WAITING` in Postgres;
- **HTTP sender side (`Suspendo.sendSignal`)**: `POST /orders/{id}/approve` and
  `POST /orders/{id}/reject` report every typed `SendSignalResult`:
  `Accepted` (`202`), `Duplicate` (`200`, via `Idempotency-Key`), and
  `WorkflowAlreadyTerminal` (`409`, once the workflow has finished);
- **bounded deadline**: if nobody approves before the deadline, `SignalPoller`
  wakes the workflow into the `notifyRejection` branch;
- **replay determinism**: when resumed, `fetch` and `charge` are skipped from
  the journal, not re-run.

Stack: Kotlin 2.4.21, Ktor 3.6.2, Kotest 6.2.7, Testcontainers. A standalone
Gradle project — no shared build with other examples.

## Requirements

- JDK 21
- Docker (for Postgres and the app container)

## Dependencies

This example targets released `io.github.suspendo-dev:suspendo-*:0.10.0` from
Maven Central — no bootstrap needed. To build against unreleased library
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

`docker-compose.yml` shrinks the approval deadline to 30 seconds
(`SUSPENDO_APPROVAL_DEADLINE: 30s`) and the step lease to 5 seconds
(`SUSPENDO_LEASE_DURATION: 5s`); the code defaults are `24h` and `30s`.
On boot, `demo-1` runs `fetch`, `charge`, and yields at the approval gate:

```
adoption worker worker-c0dcf263-… started (lease 5s, poll 1s)
signal poller started (scan interval 1s)
starting demo workflow 'demo-1' — no journal state, first run
workflow demo-1: first run — nothing journaled yet
workflow demo-1: step 'fetch' started
workflow demo-1: step 'fetch' completed
workflow demo-1: step 'charge' started (retry = exponential backoff)
workflow demo-1: step 'charge' completed
workflow demo-1: awaiting signal 'approved' (deadline 30s)
workflow demo-1: YIELDED awaiting signal 'approved' — nothing is parked, SignalPoller resumes this run
```

## The crash story — kill mid-await, restart, approve

While `demo-1` is `WAITING`, kill the app container with `SIGKILL` — no
graceful shutdown — then bring it back up while Postgres stays running:

```bash
docker kill $(docker ps -q --filter name=approval-gate-app)
docker compose up -d app
curl http://localhost:8080/orders/demo-1
# order=demo-1 status=WAITING(deadline=2026-12-02T20:18:18.174661Z)
```

The restarted worker sees the persisted `WAITING` row and does not re-run
`fetch` or `charge`:

```
adoption worker worker-1a79e352-… started (lease 5s, poll 1s)
signal poller started (scan interval 1s)
demo workflow 'demo-1' is still WAITING for signal 'approved' (deadline 2026-12-02T20:18:18.174661Z) — POST /orders/demo-1/approve or /reject
```

Now approve the order over HTTP (with an `Idempotency-Key` so retries
deduplicate safely):

```bash
curl -i -X POST -H "Idempotency-Key: approve-demo-1" http://localhost:8080/orders/demo-1/approve
# HTTP/1.1 202 Accepted
# Accepted(signalId=1) — workflow 'demo-1' approved=true

# Retrying with the same Idempotency-Key returns Duplicate without inserting a second row:
curl -i -X POST -H "Idempotency-Key: approve-demo-1" http://localhost:8080/orders/demo-1/approve
# HTTP/1.1 200 OK
# Duplicate(signalId=1) — already recorded for workflow 'demo-1'
```

Within one poll interval (`1s`), `SignalPoller` wakes `demo-1`; replay skips
`fetch` and `charge` and runs `notify`:

```
signal poller: wait 'approved' ready for workflow demo-1 — resuming
workflow demo-1: step 'fetch' already COMPLETED in the journal — replay skips it
workflow demo-1: step 'charge' already COMPLETED in the journal — replay skips it
workflow demo-1: awaiting signal 'approved' (deadline 30s)
workflow demo-1: step 'notify' started (approved)
workflow demo-1: step 'notify' completed
workflow demo-1: COMPLETED — end of body reached
```

Once the workflow finishes (`suspendo_workflows.status = 'COMPLETED'`), any
late signal is rejected without inserting an orphaned row:

```bash
curl -i -X POST http://localhost:8080/orders/demo-1/approve
# HTTP/1.1 409 Conflict
# WorkflowAlreadyTerminal(workflowId=demo-1) — workflow 'demo-1' already finished
```

## Deadline path (no approval → rejection branch) and explicit reject

Start an order and never approve it — after `SUSPENDO_APPROVAL_DEADLINE` (30s
in compose), `SignalPoller` wakes the workflow, `awaitSignalOrNull` journals
`TIMED_OUT` and returns `null`, and the run takes `notifyRejection`:

```bash
curl -X POST http://localhost:8080/orders/timeout-1
# wait ~35s, then check:
curl http://localhost:8080/orders/timeout-1
# order=timeout-1 status=COMPLETED(rejected)
```

Logs:

```
signal poller: wait 'approved' ready for workflow timeout-1 — resuming
workflow timeout-1: step 'fetch' already COMPLETED in the journal — replay skips it
workflow timeout-1: step 'charge' already COMPLETED in the journal — replay skips it
workflow timeout-1: awaiting signal 'approved' (deadline 30s)
workflow timeout-1: step 'notifyRejection' started (approval deadline expired)
workflow timeout-1: step 'notifyRejection' completed
workflow timeout-1: COMPLETED — end of body reached
```

To reject explicitly before the deadline:

```bash
curl -X POST http://localhost:8080/orders/reject-1
curl -X POST http://localhost:8080/orders/reject-1/reject
# Accepted(signalId=…) — workflow 'reject-1' approved=false
```

## HTTP endpoints

| Method & Path | Purpose |
|---|---|
| `GET /health` | Liveness probe (`ok`) |
| `GET /orders/{id}` | Inspect signal wait / completion status |
| `POST /orders/{id}` | Start (or replay) an order workflow (`202`) |
| `POST /orders/{id}/approve` | Send `approved = true` via `Suspendo.sendSignal` (optional `Idempotency-Key` header) |
| `POST /orders/{id}/reject` | Send `approved = false` via `Suspendo.sendSignal` (optional `Idempotency-Key` header) |

## Configuration

| Env var | Default | Compose | Meaning |
|---|---|---|---|
| `SUSPENDO_DB_URL` | `jdbc:postgresql://localhost:5432/suspendo` | `jdbc:postgresql://postgres:5432/suspendo` | Postgres JDBC URL |
| `SUSPENDO_DB_USER` / `SUSPENDO_DB_PASSWORD` | `suspendo` / `suspendo` | `suspendo` / `suspendo` | database credentials |
| `SUSPENDO_APPROVAL_DEADLINE` | `24h` | `30s` | bounded wait for `awaitSignalOrNull<Boolean>("approved", deadline)` |
| `SUSPENDO_STEP_DELAY` | `2s` | `2s` | simulated work per step (`fetch`, `charge`) |
| `SUSPENDO_POLL_INTERVAL` | `1s` | `1s` | `SignalPoller` scan interval |
| `SUSPENDO_LEASE_DURATION` | `30s` | `5s` | step lease lifetime; adoption waits for expiry (D5) |
| `SUSPENDO_ADOPTION_INTERVAL` | `1s` | `1s` | pause between adoption worker polls |
| `SUSPENDO_DEMO_ORDER_ID` | `demo-1` | `demo-1` | workflow started on boot when no journal state exists; blank disables |
| `PORT` | `8080` | `8080` | HTTP port |

## How the schema gets applied

The library never auto-migrates: the `suspendo-postgres` jar ships the schema as
versioned SQL migrations (`db/V1__create_step_journal.sql`,
`db/V2__create_side_effect_journal.sql`, …) as classpath resources, and the
consumer applies them. The smoke tests enumerate the resolved jar's `db/V*.sql`
entries and apply them in version order on the Testcontainers database — the same
jar provides the code under test and the schema, so the two cannot drift. This
example exercises the V1 step journal (with the run header) and the V4 signals
behind the approval gate; the other migrations add optional features this
example does not use. Running against your own Postgres? Apply the
same `db/V*.sql` files in version order — the commands in "Try it in 3 minutes"
do exactly that. The module README lists every migration and what it adds:
[suspendo-postgres](https://github.com/suspendo-dev/suspendo/blob/main/suspendo-postgres/README.md).

## Smoke test

```bash
./gradlew build
```

Compiles the example and runs the Kotest + Testcontainers smoke tests against
`postgres:17-alpine` with the `suspendo-postgres` jar's `db/V*.sql` migrations:

1. **Approve path end-to-end**: yields `WAITING`, deduplicates via
   `Idempotency-Key` (`Accepted` → `Duplicate`), wakes via `SignalPoller`,
   skips `fetch`/`charge` byte-for-byte, completes `notify`, and rejects late
   signals with `SendSignalResult.WorkflowAlreadyTerminal`.
2. **Crash mid-await → restart → still waiting → approve**: worker 1 yields at
   the gate, a fresh worker 2 (new `WorkerId`) still observes `WAITING`,
   approving wakes and completes the run with completed step payloads intact.
3. **Deadline → rejection branch**: no signal arrives before the short deadline;
   `SignalPoller` wakes the run, marks the wait `TIMED_OUT`, and executes
   `notifyRejection`.
