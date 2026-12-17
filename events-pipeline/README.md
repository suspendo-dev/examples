# Events Pipeline — a workflow publishes progress, an HTTP caller polls it

> *The workflow never yielded and never waited — it published, and the caller read the row.*

A document pipeline — `download → extract-text → translate → index → render` — that
publishes `publishEvent<Int>("progress", k)` after each stage and a final
`publishEvent("result-url", url)`, while an HTTP caller polls the latest value with
`Suspendo.pollEvent` — in one small Ktor 3 app backed by PostgreSQL, using only public
[Suspendo](https://github.com/suspendo-dev/suspendo) APIs: `Suspendo.workflow`,
`WorkflowContext.step`, `WorkflowContext.publishEvent`, `Suspendo.pollEvent`,
`PostgresJournal`, and the `Suspendo` Ktor plugin.

What this example demonstrates (**outbound workflow events**, design notes D21):

- **the poll-not-yield shape**: the workflow never blocks on the caller — it publishes
  and moves on; `GET /documents/{id}/progress` calls `Suspendo.pollEvent` — one plain
  read of the latest row, answered immediately, no wait, no loop, no consumption;
- **latest-write-wins**: `progress` is re-published after every stage, and the five
  publishes collapse onto one row — the poll answers the latest value, not the first;
- **a final result event**: `result-url` is published once when the pipeline finishes
  and stays readable forever (a row has no lifecycle — many readers poll it forever);
- **`null` means "nothing readable"**: a poll before the first publish (or of an
  unknown name) answers `null` — the HTTP layer renders it as `404`;
- **crash-safe resume**: kill the app mid-run, restart — the workflow resumes with the
  completed stages skipped, and the progress event row survives under the same id,
  refreshed by the resumed run.

Stack: Kotlin 2.4.21, Ktor 3.6.2, Kotest 6.2.7, Testcontainers. A standalone
Gradle project — no shared build with other examples.

## Requirements

- JDK 21
- Docker (for Postgres and the app container)

## Dependencies

This example targets released `io.github.suspendo-dev:suspendo-{core,postgres,ktor}:0.11.0`
from Maven Central — no bootstrap needed. To build against unreleased library
`main` instead, publish it into your local Maven repository — `mavenLocal()`
is already in `build.gradle.kts` — then run tasks here with `-PsuspendoVersion=<version>`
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

`docker-compose.yml` shrinks the stage work to 5 seconds (`SUSPENDO_STAGE_DELAY: 5s` —
a ~25s demo run, long enough to kill mid-run) and the step lease to 5 seconds
(`SUSPENDO_LEASE_DURATION: 5s`; the code defaults are `2s` and `30s`). On boot,
`demo-1` starts through the five-stage pipeline, publishing progress after each stage:

```
adoption worker worker-93c9c78f-… started (lease 5s, poll 1s)
starting demo document 'demo-1' — no journal state, first run
workflow demo-1: first run — nothing journaled yet
workflow demo-1: stage 'download' started
workflow demo-1: stage 'download' completed
workflow demo-1: published event 'progress' = 1 of 5
workflow demo-1: stage 'extract-text' started
workflow demo-1: stage 'extract-text' completed
workflow demo-1: published event 'progress' = 2 of 5
```

## Watching progress from another terminal

Start a document yourself (the id is yours to choose; an empty body generates one):

```bash
curl -i -X POST -H "Content-Type: application/json" \
     -d '{"id": "poll-1"}' http://localhost:8080/documents
# HTTP/1.1 202 Accepted
# document 'poll-1' started — poll GET /documents/poll-1/progress
```

Poll immediately — before the first stage completes the poll answers `404`:

```bash
curl -i http://localhost:8080/documents/poll-1/progress
# HTTP/1.1 404 Not Found
# no progress published for document 'poll-1' yet — 404 until the first stage completes
```

A few seconds later the same poll reads the journaled row:

```bash
curl http://localhost:8080/documents/poll-1/progress
# document=poll-1 progress=2/5 publishedAt=2026-12-05T16:38:03.602971Z
```

The result endpoint stays `404` while the pipeline runs:

```bash
curl -i http://localhost:8080/documents/poll-1
# HTTP/1.1 404 Not Found
# no result published for document 'poll-1' yet — the pipeline is not finished (see /progress)
```

…until the final publish lands:

```bash
curl http://localhost:8080/documents/demo-1
# document=demo-1 result=https://docs.example.com/demo-1 publishedAt=2026-12-05T16:36:21.664599Z
```

## The crash story — kill mid-run, restart, the progress row survives

Kill the app container with `SIGKILL` — no graceful shutdown — while a document is
mid-pipeline (here `demo-1` had published progress 1–3 and was inside `index`), then
bring it back up while Postgres stays running:

```bash
docker kill $(docker compose ps -q app)
docker compose up -d app
```

The restarted process neither restarts the document nor loses the events: the demo
starter sees journal state and leaves the run to the recovery loop, the adoption
worker re-claims the orphaned stage once its lease expires, and the replay skips the
completed stages — re-publishing their progress values onto the same row (a refresh,
never a duplicate) before continuing from where the crash interrupted:

```
adoption worker worker-d736b448-… started (lease 5s, poll 1s)
demo document 'demo-1' already has journal state — recovery loop owns it
adopted workflow demo-1 — stage 'index' (attempt 1) re-executes
workflow demo-1: stage 'download' already COMPLETED in the journal — replay skips it
workflow demo-1: stage 'extract-text' already COMPLETED in the journal — replay skips it
workflow demo-1: stage 'translate' already COMPLETED in the journal — replay skips it
workflow demo-1: published event 'progress' = 1 of 5
workflow demo-1: published event 'progress' = 2 of 5
workflow demo-1: published event 'progress' = 3 of 5
workflow demo-1: stage 'index' started
workflow demo-1: stage 'index' completed
workflow demo-1: published event 'progress' = 4 of 5
workflow demo-1: stage 'render' started
workflow demo-1: stage 'render' completed
workflow demo-1: published event 'progress' = 5 of 5
workflow demo-1: published event 'result-url' = https://docs.example.com/demo-1
workflow demo-1: COMPLETED — end of body reached
```

Polling across the restart shows one continuous progression under the same id —
`progress=3/5` before the kill, `4/5` and `5/5` after it, then the result:

```bash
curl http://localhost:8080/documents/demo-1/progress
# document=demo-1 progress=4/5 publishedAt=2026-12-05T16:36:16.602662Z
curl http://localhost:8080/documents/demo-1
# document=demo-1 result=https://docs.example.com/demo-1 publishedAt=2026-12-05T16:36:21.664599Z
```

## HTTP endpoints

| Method & Path | Purpose |
|---|---|
| `GET /health` | Liveness probe (`ok`) |
| `POST /documents` | Start a document pipeline (`202`); optional JSON body `{"id":"…"}`, blank body generates an id |
| `GET /documents/{id}/progress` | `Suspendo.pollEvent<Int>("progress")` — the latest stage count, `404` before the first publish |
| `GET /documents/{id}` | `Suspendo.pollEvent<String>("result-url")` — the result URL, `404` until the pipeline finishes |

## Configuration

| Env var | Default | Compose | Meaning |
|---|---|---|---|
| `SUSPENDO_DB_URL` | `jdbc:postgresql://localhost:5432/suspendo` | `jdbc:postgresql://postgres:5432/suspendo` | Postgres JDBC URL |
| `SUSPENDO_DB_USER` / `SUSPENDO_DB_PASSWORD` | `suspendo` / `suspendo` | `suspendo` / `suspendo` | database credentials |
| `SUSPENDO_STAGE_DELAY` | `2s` | `5s` | simulated work per stage (the demo run is five stages) |
| `SUSPENDO_LEASE_DURATION` | `30s` | `5s` | step lease lifetime; adoption waits for expiry (D5) |
| `SUSPENDO_ADOPTION_INTERVAL` | `1s` | `1s` | pause between adoption worker polls |
| `SUSPENDO_DEMO_DOCUMENT_ID` | `demo-1` | `demo-1` | document started on boot when no journal state exists; blank disables |
| `PORT` | `8080` | `8080` | HTTP port |

## How the schema gets applied

The library never auto-migrates: the `suspendo-postgres` jar ships the schema as
versioned SQL migrations (`db/V1__create_step_journal.sql`,
`db/V2__create_side_effect_journal.sql`, …) as classpath resources, and the
consumer applies them. The smoke tests enumerate the resolved jar's `db/V*.sql`
entries and apply them in version order on the Testcontainers database — the same
jar provides the code under test and the schema, so the two cannot drift. This
example exercises the V1 journal (steps, timers, and the run-header table) and
the V9 `suspendo_workflow_events` table behind `publishEvent`/`pollEvent`; the
other migrations add optional features this example does not use. Running
against your own Postgres? Apply the same `db/V*.sql` files in version order —
the commands in "Try it in 3 minutes" do exactly that. The module README lists
every migration and what it adds:
[suspendo-postgres](https://github.com/suspendo-dev/suspendo/blob/main/suspendo-postgres/README.md).

## Smoke test

```bash
./gradlew build
```

Compiles the example and runs the Kotest + Testcontainers smoke tests against
`postgres:17-alpine` with the `suspendo-postgres` jar's `db/V*.sql` migrations:

1. **Round trip**: the five-stage pipeline publishes `progress` five times — the poll
   returns the latest (`5`), then `result-url` returns the URL.
2. **Kill mid-run → adoption resume**: worker 1 is cancelled two stages in, a fresh
   worker 2 (new `WorkerId`) adopts the orphaned stage after lease expiry, the
   completed stages stay skipped, and the progress row survives under the same id,
   ending at the latest value with the result event readable.
3. **`after` bookmark**: a poll with `after = publishedAt` answers `null` while
   nothing newer exists; a re-published name (replay refresh of the same row) is
   detected — the new `publishedAt` is strictly later.
4. **Unknown name / unknown document**: the poll answers `null` — the shape the HTTP
   layer renders as `404`.
