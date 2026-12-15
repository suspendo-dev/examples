# Ktor + PostgreSQL — the order workflow

The pitch workflow — `fetch → charge → delayUntil("remind", 24h) → notify` — on a
Ktor 3 server, journaled in PostgreSQL, using only public
[Suspendo](https://github.com/suspendo-dev/suspendo) APIs: `Suspendo.workflow`,
`WorkflowContext.step` / `delayUntil`, `TimerPoller`, `PostgresJournal`
(`claimNext` / `renewWorkflowLease` included; durable timers are native to it),
and the `Suspendo` Ktor plugin. **Suspend a step, survive a crash.**

What this example demonstrates:

- the basic `step` DSL, including a retry policy (`step("charge", retry = Backoff.exponential())`);
- a durable sleep — the run *yields* at `delayUntil`, and a `TimerPoller` re-invokes it when the timer is due;
- lease-based recovery (D5) — a run orphaned by a crash is re-adopted once its lease expires;
- drain-aware shutdown — workers stop pulling before the server stops;
- the crash story: kill the process mid-run, restart — the run finishes by itself.

Stack: Kotlin 2.4.21, Ktor 3.6.2, Kotest 6.2.7, Testcontainers. A standalone
Gradle project — no shared build with other examples.

## Requirements

- JDK 21
- Docker (for Postgres and the app container)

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

`docker-compose.yml` shrinks the durable sleep to 5 seconds
(`SUSPENDO_REMIND_DELAY: 5s`) and the step lease to 5 seconds
(`SUSPENDO_LEASE_DURATION: 5s`); the code defaults are `24h` and `30s`. Expect:

```
adoption worker worker-7df381ed-… started (lease 5s, poll 1s)
timer poller started (scan interval 1s)
starting demo workflow 'demo-1' — no journal state, first run
workflow demo-1: first run — nothing journaled yet
workflow demo-1: step 'fetch' started
workflow demo-1: step 'fetch' completed
workflow demo-1: step 'charge' started (retry = exponential backoff)
workflow demo-1: step 'charge' completed
workflow demo-1: entering durable sleep 'remind' for 5s
workflow demo-1: YIELDED at durable sleep 'remind' — nothing is parked, the timer poller resumes this run
timer poller: 'remind' due for workflow demo-1 — resuming the run
workflow demo-1: step 'fetch' already COMPLETED in the journal — replay skips it
workflow demo-1: step 'charge' already COMPLETED in the journal — replay skips it
workflow demo-1: step 'notify' started (after the durable sleep)
workflow demo-1: step 'notify' completed
workflow demo-1: COMPLETED — end of body reached
```

Nothing parked, nothing polled by hand: the run ended at the durable sleep, and
the journal woke it when the timer came due.

## The crash story

While the log shows `step 'charge' started`, kill the app container — SIGKILL,
no graceful shutdown, exactly what a node crash looks like:

```bash
docker kill $(docker ps -q --filter name=app-1)
docker compose up -d app
```

Steps sleep `SUSPENDO_STEP_DELAY` (4s in compose) so there is time to hit them
mid-flight, and the killed worker's lease (`SUSPENDO_LEASE_DURATION`, 5s in
compose) expires while Postgres stays up. After the restart the adoption worker
claims the orphaned run, completed steps are skipped, and the interrupted one
re-executes (real lines from a validated run):

```
adoption worker worker-7df381ed-… started (lease 5s, poll 1s)
adopted workflow demo-1 — step 'charge' (attempt 1) re-executes, completed steps are skipped
demo workflow 'demo-1' has journal state — the adoption worker and timer poller own its recovery
workflow demo-1: step 'fetch' already COMPLETED in the journal — replay skips it
workflow demo-1: step 'charge' started (retry = exponential backoff)      # was killed mid-flight — re-executes
workflow demo-1: step 'charge' completed
workflow demo-1: entering durable sleep 'remind' for 5s
workflow demo-1: YIELDED at durable sleep 'remind' — nothing is parked, the timer poller resumes this run
timer poller: 'remind' due for workflow demo-1 — resuming the run
workflow demo-1: step 'fetch' already COMPLETED in the journal — replay skips it
workflow demo-1: step 'charge' already COMPLETED in the journal — replay skips it
workflow demo-1: step 'notify' started (after the durable sleep)
workflow demo-1: step 'notify' completed
workflow demo-1: COMPLETED — end of body reached
```

If you kill *after* the sleep started instead, the journal already holds a
pending timer — the restart does not re-launch the run, the poller picks it up:

```
demo workflow 'demo-1' is asleep at 'remind' until 2026-… — the timer poller resumes it
```

The division of labor is the public journal protocol itself: a run asleep at a
durable sleep has only COMPLETED step rows, which nothing claims; a run killed
mid-step has a non-terminal row whose lease expires, which the adoption worker
claims (`FOR UPDATE SKIP LOCKED`) and replays.

## Drain-aware shutdown

`docker compose stop app` (SIGTERM) shows workers stopping before the server:

```
server stopping — Suspendo workers drain (stop pulling) first
adoption worker and timer poller stopped, in-flight invocations cancelled — workers drained: Drained
server stopped
```

The drain (stop pulling new work, wait for in-flight work) is bounded by the
plugin's `drainTimeout`; a cancelled step is unfinished, not failed — its lease
expires and the next boot re-adopts it.

## Run your own orders

```bash
curl http://localhost:8080/health
curl -X POST http://localhost:8080/orders/my-order-7
```

Every invocation replays by workflow id: a POST for an id whose steps already
completed returns their journaled payloads without re-running them — and a
POSTed run is recovered exactly like the demo order if the app dies mid-step.

## Configuration

| Env var | Default | Meaning |
|---|---|---|
| `SUSPENDO_DB_URL` | `jdbc:postgresql://localhost:5432/suspendo` | Postgres JDBC URL |
| `SUSPENDO_DB_USER` / `SUSPENDO_DB_PASSWORD` | `suspendo` / `suspendo` | database credentials |
| `SUSPENDO_REMIND_DELAY` | `24h` | the durable sleep in the workflow (`5s`, `500ms`…) |
| `SUSPENDO_STEP_DELAY` | `2s` | simulated work per step — the kill window |
| `SUSPENDO_POLL_INTERVAL` | `1s` | timer poller scan interval |
| `SUSPENDO_LEASE_DURATION` | `30s` | step lease lifetime; adoption waits for expiry (D5) |
| `SUSPENDO_ADOPTION_INTERVAL` | `1s` | pause between adoption worker polls |
| `SUSPENDO_DEMO_ORDER_ID` | `demo-1` | workflow started on boot when the journal has no state for it; blank disables |
| `PORT` | `8080` | HTTP port |

## How the schema gets applied

The library never auto-migrates: the `suspendo-postgres` jar ships the schema as
versioned SQL migrations (`db/V1__create_step_journal.sql`,
`db/V2__create_side_effect_journal.sql`, …) as classpath resources, and the
consumer applies them. The smoke tests enumerate the resolved jar's `db/V*.sql`
entries and apply them in version order on the Testcontainers database — the same
jar provides the code under test and the schema, so the two cannot drift. This
example exercises the V1 journal — step journal, leases, and the durable-timer
table `suspendo_timer_journal` the native timers live in; the other migrations
add optional features this example does not use. Running against your own
Postgres? Apply the same `db/V*.sql` files in version order — the commands in
"Try it in 3 minutes" do exactly that. The module README lists every migration
and what it adds:
[suspendo-postgres](https://github.com/suspendo-dev/suspendo/blob/main/suspendo-postgres/README.md).

## Notes on M1 scope — read before reusing this

- The `Suspendo` Ktor plugin provides the worker lifecycle and drain-aware
  shutdown; its worker host is idle until the claim protocol is integrated into
  the plugin. The intended M1 host wiring — used here — invokes
  `Suspendo.workflow` from a request handler / startup hook, runs the adoption
  worker for lease recovery, and a `TimerPoller` for wake-ups.
- The adoption loop in `Main.kt` mirrors the library's
  [PostgresWorker](https://github.com/suspendo-dev/suspendo) (claim with
  `FOR UPDATE SKIP LOCKED`, replay with a bounded heartbeat), written out with
  public protocol APIs so the adoption log lines the crash story leans on stay
  visible in the demo.
- `suspendo-postgres` implements the full `Journal` protocol in one
  `PostgresJournal`: the step journal (D3), durable timers (D4) —
  `lookupTimer` / `scheduleTimer` / `pollDueTimers` / `markTimerFired` are
  native — and leases (D5). The example wires that journal directly; there is
  no example-side timer code.
- Delivery is at-least-once: a killed mid-step run re-executes that step, and a
  timer can be re-delivered before its resumed run consumes it. Step bodies
  must be idempotent (or dedupe externally by `workflowId + step name`).

## Smoke test

```bash
./gradlew build
```

compiles the example and runs the Kotest smoke tests against a Testcontainers
Postgres: (1) the full durable-sleep cycle — first invocation yields at the
sleep, the poller resumes it, a final replay skips the completed steps
byte-for-byte (payloads unchanged in the journal); (2) lease recovery — a run
orphaned mid-step (RUNNING row, expired lease) is claimed via `claimNext`,
replayed, and finishes past its sleep.

## Bootstrap: publish Suspendo to Maven Local (optional)

Released Suspendo versions resolve from Maven Central — the example depends on
`io.github.suspendo-dev:suspendo-core/postgres/ktor:0.10.0` by default. To build
against unreleased library sources, publish them into your local Maven
repository (`~/.m2`) — `mavenLocal()` is already in this build:

```bash
git clone https://github.com/suspendo-dev/suspendo
cd suspendo
./gradlew publishToMavenLocal
```

Re-run `publishToMavenLocal` after pulling newer library sources.

Run tasks here with the `-PsuspendoVersion` override — no `build.gradle.kts`
edit needed:

```bash
./gradlew <task> -PsuspendoVersion=<version>
```
