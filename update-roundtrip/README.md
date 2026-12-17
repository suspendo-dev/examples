# Update Round Trip — ask a running workflow a question, await the durable answer

> *The caller sent an update, the workflow answered it, and both sides remembered.*

An order workflow with a durable fraud-check question —
`risk-check → awaitUpdateOrNull<FraudAnswer>("fraud-answer", deadline) → replyUpdate(decision) → approved ? ship : reject` —
in one small Ktor 3 app backed by PostgreSQL, using only public
[Suspendo](https://github.com/suspendo-dev/suspendo) APIs: `Suspendo.workflow`,
`WorkflowContext.step`, `WorkflowContext.awaitUpdateOrNull`, `WorkflowContext.replyUpdate`,
`Suspendo.sendUpdate`, `UpdateHandle.reply`, `SignalPoller`, `PostgresJournal`, and the
`Suspendo` Ktor plugin.

What this example demonstrates (**updates-with-result**, design notes D19):

- **the round trip**: `POST /orders/{id}/fraud-answer` calls `Suspendo.sendUpdate`, the
  workflow consumes it at its `awaitUpdateOrNull` gate, journals a reply via
  `WorkflowContext.replyUpdate` — and the same HTTP response shows the producer's
  `UpdateHandle.reply` resolving from the durable reply row;
- **typed send outcomes**: every `SendUpdateResult` is surfaced — `Accepted` (`202`),
  `Duplicate` (`200`, via `Idempotency-Key`), and `WorkflowAlreadyTerminal` (`409`, once
  the workflow has finished);
- **one reply, many callers**: the `Duplicate` sender polls the *original* update's
  handle — both callers read the same journaled reply;
- **crash-safe waiting**: kill the app while the order waits for the fraud answer,
  restart — the wait is still `WAITING` in Postgres; answering after the restart
  completes the run;
- **bounded deadline**: if nobody answers before the deadline, `SignalPoller` wakes the
  workflow, the wait journals `TIMED_OUT`, and the run takes the `reject` branch.

Stack: Kotlin 2.4.21, Ktor 3.6.2, Kotest 6.2.7, Testcontainers. A standalone
Gradle project — no shared build with other examples.

## Requirements

- JDK 21
- Docker (for Postgres and the app container)

## Dependencies

This example targets released `io.github.suspendo-dev:suspendo-*:0.11.0` from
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
./gradlew installDist                # host build: resolves Suspendo 0.11.0 from Maven Central
docker compose up -d --wait postgres # postgres (5432) — starts empty; --wait blocks until healthy
# Apply the schema from the suspendo-postgres jar: it ships the migrations as
# db/V*.sql classpath resources and never auto-applies them.
curl -fsSL -o /tmp/suspendo-postgres.jar \
  https://repo1.maven.org/maven2/io/github/suspendo-dev/suspendo-postgres/0.11.0/suspendo-postgres-0.11.0.jar
mkdir -p /tmp/suspendo-db && unzip -j -o /tmp/suspendo-postgres.jar 'db/V*.sql' -d /tmp/suspendo-db
for f in $(ls /tmp/suspendo-db/V*.sql | sort -V); do docker compose exec -T postgres psql -U suspendo -d suspendo < "$f"; done
docker compose up --build -d         # the app (8080)
docker compose logs -f app
```

`docker-compose.yml` shrinks the fraud deadline to 30 seconds
(`SUSPENDO_FRAUD_DEADLINE: 30s`) and the step lease to 5 seconds
(`SUSPENDO_LEASE_DURATION: 5s`); the code defaults are `24h` and `30s`.
On boot, `demo-1` runs `risk-check` and yields at the fraud gate:

```
adoption worker worker-c0dcf263-… started (lease 5s, poll 1s)
signal poller started (scan interval 1s)
starting demo workflow 'demo-1' — no journal state, first run
workflow demo-1: first run — nothing journaled yet
workflow demo-1: step 'risk-check' started
workflow demo-1: step 'risk-check' completed
workflow demo-1: awaiting update 'fraud-answer' (deadline 30s)
workflow demo-1: YIELDED awaiting update 'fraud-answer' — nothing is parked, SignalPoller resumes this run
```

## The money shot — the full round trip in two terminals

The workflow is paused at the fraud gate. From another terminal, answer it (the
endpoint returns only after the workflow's journaled reply arrives — here ~1 poll
interval later):

```bash
curl -i -X POST -H "Idempotency-Key: answer-demo-1" -H "Content-Type: application/json" \
     -d '{"approved": true, "reviewer": "fraud-model-v2", "reason": "clean history"}' \
     http://localhost:8080/orders/demo-1/fraud-answer
# HTTP/1.1 202 Accepted
# Accepted(updateId=1) — workflow 'demo-1' answered; reply received: FraudDecision(outcome=ship, approved=true, reviewer=fraud-model-v2 reason=clean history)
```

While that call was parked, the workflow consumed the update, journaled its reply,
and finished:

```
signal poller: wait 'fraud-answer' ready for workflow demo-1 — resuming
workflow demo-1: step 'risk-check' already COMPLETED in the journal — replay skips it
workflow demo-1: awaiting update 'fraud-answer' (deadline 30s)
workflow demo-1: update 'fraud-answer' consumed (approved=true) — reply journaled, producer's UpdateHandle.reply resolves
workflow demo-1: step 'ship' started (approved by fraud-model-v2)
workflow demo-1: step 'ship' completed
workflow demo-1: COMPLETED — end of body reached
```

```bash
curl http://localhost:8080/orders/demo-1
# order=demo-1 status=COMPLETED(shipped)
```

Retries are safe: start a fresh order — `curl -X POST http://localhost:8080/orders/retry-1` —
and fire the same answer twice, two terminals, back to back. **Both** requests must
be sent while the first one is still blocked (the workflow is still at its gate
until it consumes the update). The second `sendUpdate` deduplicates
against the original update (no second row), and **both** callers' handles read
the same journaled reply:

```bash
curl -X POST http://localhost:8080/orders/retry-1   # fresh order — yields at the fraud gate like demo-1 did

# terminal A, then terminal B immediately after (retry-1 has not resumed yet):
curl -i -X POST -H "Idempotency-Key: answer-retry-1" -H "Content-Type: application/json" \
     -d '{"approved": true, "reviewer": "fraud-model-v2", "reason": "clean history"}' \
     http://localhost:8080/orders/retry-1/fraud-answer
# HTTP/1.1 202 Accepted
# Accepted(updateId=1) — workflow 'retry-1' answered; reply received: FraudDecision(outcome=ship, approved=true, reviewer=fraud-model-v2 reason=clean history)

curl -i -X POST -H "Idempotency-Key: answer-retry-1" -H "Content-Type: application/json" \
     -d '{"approved": true, "reviewer": "fraud-model-v2", "reason": "clean history"}' \
     http://localhost:8080/orders/retry-1/fraud-answer
# HTTP/1.1 200 OK
# Duplicate(updateId=1) — same answer already recorded for workflow 'retry-1'; reply received: FraudDecision(outcome=ship, approved=true, reviewer=fraud-model-v2 reason=clean history)
```

Once the workflow finishes (`suspendo_workflows.status = 'COMPLETED'`), any late
answer is rejected without inserting an orphaned row — answer the completed
`demo-1` again:

```bash
curl -i -X POST -H "Content-Type: application/json" \
     -d '{"approved": false, "reviewer": "late-model", "reason": "too late"}' \
     http://localhost:8080/orders/demo-1/fraud-answer
# HTTP/1.1 409 Conflict
# WorkflowAlreadyTerminal(workflowId=demo-1) — workflow 'demo-1' already finished
```

## The crash story — kill mid-await, restart, answer

While an order is `WAITING`, kill the app container with `SIGKILL` — no graceful
shutdown — then bring it back up while Postgres stays running:

```bash
curl -X POST http://localhost:8080/orders/crash-1     # yields at the fraud gate
docker kill $(docker ps -q --filter name=update-roundtrip-app)
docker compose up -d app
curl http://localhost:8080/orders/crash-1
# order=crash-1 status=WAITING(deadline=2026-12-04T20:18:18.174661Z)
```

The restarted app sees the persisted `WAITING` row and does not re-run
`risk-check`: the run stays parked at the gate it yielded at (`YIELDED awaiting
update 'fraud-answer'`, journaled on the first run) until the answer arrives.
The boot-time demo-order check only covers compose's demo order (`demo-1`, via
`SUSPENDO_DEMO_ORDER_ID`) — the manually started `crash-1` is owned by the
recovery loops:

```
adoption worker worker-1a79e352-… started (lease 5s, poll 1s)
signal poller started (scan interval 1s)
demo workflow 'demo-1' already has journal state — recovery loops own it
```

Now answer — the round trip still completes, from a process that was never alive
when the question was asked:

```bash
curl -i -X POST -H "Idempotency-Key: answer-crash-1" -H "Content-Type: application/json" \
     -d '{"approved": true, "reviewer": "human-reviewer", "reason": "verified by phone"}' \
     http://localhost:8080/orders/crash-1/fraud-answer
# HTTP/1.1 202 Accepted
# Accepted(updateId=2) — workflow 'crash-1' answered; reply received: FraudDecision(outcome=ship, approved=true, reviewer=human-reviewer reason=verified by phone)
```

## Deadline path (no answer → reject branch)

Start an order and never answer it — after `SUSPENDO_FRAUD_DEADLINE` (30s in
compose), `SignalPoller` wakes the workflow, `awaitUpdateOrNull` journals
`TIMED_OUT` and returns `null`, and the run takes `reject` without ever journaling
a reply:

```bash
curl -X POST http://localhost:8080/orders/timeout-1
# wait ~35s, then check:
curl http://localhost:8080/orders/timeout-1
# order=timeout-1 status=COMPLETED(rejected)
```

Logs:

```
signal poller: wait 'fraud-answer' ready for workflow timeout-1 — resuming
workflow timeout-1: step 'risk-check' already COMPLETED in the journal — replay skips it
workflow timeout-1: awaiting update 'fraud-answer' (deadline 30s)
workflow timeout-1: fraud deadline expired — journaling reject without a reply
workflow timeout-1: step 'reject' started (fraud deadline expired)
workflow timeout-1: step 'reject' completed
workflow timeout-1: COMPLETED — end of body reached
```

## HTTP endpoints

| Method & Path | Purpose |
|---|---|
| `GET /health` | Liveness probe (`ok`) |
| `GET /orders/{id}` | Inspect update wait / completion status |
| `POST /orders/{id}` | Start (or replay) an order workflow (`202`) |
| `POST /orders/{id}/fraud-answer` | `Suspendo.sendUpdate` the JSON answer `{"approved":bool,"reviewer":str,"reason":str}` (optional `Idempotency-Key` header); the response waits (up to `SUSPENDO_REPLY_TIMEOUT`) for the workflow's journaled reply |

## Configuration

| Env var | Default | Compose | Meaning |
|---|---|---|---|
| `SUSPENDO_DB_URL` | `jdbc:postgresql://localhost:5432/suspendo` | `jdbc:postgresql://postgres:5432/suspendo` | Postgres JDBC URL |
| `SUSPENDO_DB_USER` / `SUSPENDO_DB_PASSWORD` | `suspendo` / `suspendo` | `suspendo` / `suspendo` | database credentials |
| `SUSPENDO_FRAUD_DEADLINE` | `24h` | `30s` | bounded wait for `awaitUpdateOrNull<FraudAnswer>("fraud-answer", deadline)` |
| `SUSPENDO_REPLY_TIMEOUT` | `15s` | `15s` | how long `POST /fraud-answer` polls `UpdateHandle.reply` for the journaled decision |
| `SUSPENDO_STEP_DELAY` | `2s` | `2s` | simulated work per step (`risk-check`) |
| `SUSPENDO_POLL_INTERVAL` | `1s` | `1s` | `SignalPoller` scan interval |
| `SUSPENDO_LEASE_DURATION` | `30s` | `5s` | step lease lifetime; adoption waits for expiry (D5) |
| `SUSPENDO_ADOPTION_INTERVAL` | `1s` | `1s` | pause between adoption worker polls |
| `SUSPENDO_DEMO_ORDER_ID` | `demo-1` | `demo-1` | workflow started on boot when no journal state exists; blank disables |
| `PORT` | `8080` | `8080` | HTTP port |

The D19 deadline pair is independent: the workflow-side wait deadline
(`SUSPENDO_FRAUD_DEADLINE`) and the caller-side reply-poll bound
(`SUSPENDO_REPLY_TIMEOUT`) expire separately — either side timing out never moves
the other.

## How the schema gets applied

The library never auto-migrates: the `suspendo-postgres` jar ships the schema as
versioned SQL migrations (`db/V1__create_step_journal.sql` and onward — steps,
leases, timers, side effects, schedules, signals, queue items, the failure
policy, and the update replies the round trip uses) as classpath resources, and
the consumer applies them. The smoke tests
enumerate the resolved jar's `db/V*.sql` entries and apply them in version order
on the Testcontainers database — the same jar provides the code under test and
the schema, so the two cannot drift. Running against your own Postgres? Apply
the same `db/V*.sql` files in version order — the commands in "Try it in 3
minutes" do exactly that. The module README lists every migration and what it
adds:
[suspendo-postgres](https://github.com/suspendo-dev/suspendo/blob/main/suspendo-postgres/README.md).

## Smoke test

```bash
./gradlew build
```

Compiles the example and runs the Kotest + Testcontainers smoke tests against
`postgres:17-alpine` with the `suspendo-postgres` jar's `db/V*.sql` migrations:

1. **Round trip end-to-end**: yields `WAITING`, `sendUpdate` → `Accepted`,
   `SignalPoller` wakes the run, the workflow consumes the update, journals its
   reply, completes `ship` — and the producer's `UpdateHandle.reply` resolves to
   the journaled `FraudDecision`; late answers get
   `SendUpdateResult.WorkflowAlreadyTerminal`.
2. **Crash mid-await → restart → still waiting → answer**: worker 1 yields at the
   gate, a fresh worker 2 (new `WorkerId`) still observes `WAITING`, answering
   after the restart wakes and completes the run with completed step payloads
   intact.
3. **Deadline → reject branch**: no answer arrives before the short deadline;
   `SignalPoller` wakes the run, marks the wait `TIMED_OUT`, and executes
   `reject` without a journaled reply.
4. **Dedup**: the same `Idempotency-Key` returns `Duplicate` with the original
   `updateId` (sent twice while the workflow waits), and both caller handles
   read the same journaled reply; once the run's header is terminal, the header
   check precedes dedup and the late re-send gets `WorkflowAlreadyTerminal`.
