-- The Suspendo DDL this example needs, copied verbatim from suspendo-postgres
-- (the module ships the scripts as resources and never auto-migrates):
--
--   V1__create_step_journal.sql  — the step journal (D3), the durable timer
--                                  journal (D4), and the workflow run-header
--                                  table (issue #60);
--   V9__workflow_events.sql      — suspendo_workflow_events (D21), the table
--                                  behind WorkflowContext.publishEvent and
--                                  Suspendo.pollEvent.
--
-- Running against your own Postgres? Apply those two scripts in order first.

-- Suspendo journal (design notes, D3 — journal-first storage; D4 — durable
-- timers; D5 — leases). Apply this migration to the database before using
-- PostgresJournal; the module ships it as a resource and never auto-migrates.
--
-- Clock contract: time is owned by the database. updated_at is written by
-- now() on every insert/update and lease_until by now() + interval — the
-- application never passes timestamps for those columns, so lease queries
-- (D5) compare against database time only. Timer rows (D4) carry the due
-- instant the engine scheduled, and their delivery is additionally gated by
-- now() — see PostgresJournal.pollDueTimers.
--
-- PRIMARY KEY (workflow_id, step_name) provides the UNIQUE constraint the
-- M1 issue asks for; attempt and updated_at are maintained by the journal's
-- upserts (see PostgresJournal). V1 is extended in place with lease columns
-- (pre-release M1), with the timer journal table (issue #34, pre-release),
-- and with the workflow run-header table (issue #60, pre-release; no shipped
-- schema to migrate from).

CREATE TABLE IF NOT EXISTS suspendo_step_journal (
    workflow_id   text        NOT NULL,
    step_name     text        NOT NULL,
    status        text        NOT NULL CHECK (status IN ('RUNNING', 'COMPLETED', 'FAILED')),
    payload       jsonb       NULL,
    error_message text        NULL,
    retryable     boolean     NULL,
    attempt       int         NOT NULL DEFAULT 1,
    updated_at    timestamptz NOT NULL DEFAULT now(),
    leased_by     text        NULL,
    lease_until   timestamptz NULL,
    PRIMARY KEY (workflow_id, step_name)
);

CREATE INDEX IF NOT EXISTS suspendo_step_journal_due
    ON suspendo_step_journal (lease_until ASC NULLS FIRST, updated_at ASC)
    WHERE status <> 'COMPLETED';

-- Timer half (design notes, D4 — durable sleep is a record, not a delay).
-- The sleep is the row: scheduleTimer appends it, the poller delivers it once
-- due, and the resumed run consumes it via markTimerFired (SCHEDULED ->
-- FIRED, at-least-once). PRIMARY KEY (workflow_id, timer_name) is the UNIQUE
-- constraint behind scheduleTimer's replace-on-ref and markTimerFired's
-- transactional consume.
CREATE TABLE IF NOT EXISTS suspendo_timer_journal (
    workflow_id text        NOT NULL,
    timer_name  text        NOT NULL,
    due_at      timestamptz NOT NULL,
    status      text        NOT NULL CHECK (status IN ('SCHEDULED', 'FIRED')),
    PRIMARY KEY (workflow_id, timer_name)
);

-- Mirrors the lease index pattern: a partial index shaped to the scan's
-- filter and delivery order, so pollDueTimers is a single narrow indexed
-- read and FIRED rows (the steady-state majority) never enter the index.
CREATE INDEX IF NOT EXISTS suspendo_timer_journal_due
    ON suspendo_timer_journal (due_at ASC, workflow_id ASC, timer_name ASC)
    WHERE status = 'SCHEDULED';

-- Workflow run header (issue #60 — the minimal D10 run-header pulled
-- forward). One row per workflow run: the workflow-level verdict the worker
-- adoption loop honors. PostgresWorker marks a replayed run COMPLETED when
-- its body returns, journal.kill marks it FAILED, journal.retry reopens it
-- RUNNING, and every step start keeps it RUNNING via markRunning. claimNext
-- skips step rows whose header is terminal (COMPLETED/FAILED), which is what
-- eliminates the deleted-step infinite re-claim loop: a replayed run that no
-- longer calls a journaled step finalizes its header, and the orphaned row is
-- never claimed again. Step rows without a header (journals written before
-- this table existed) stay claimable. The same clock contract as above:
-- updated_at is written by now() only, never by the application.
CREATE TABLE IF NOT EXISTS suspendo_workflows (
    workflow_id text        NOT NULL PRIMARY KEY,
    status      text        NOT NULL CHECK (status IN ('RUNNING', 'COMPLETED', 'FAILED')),
    updated_at  timestamptz NOT NULL DEFAULT now(),
    fence       bigint      NOT NULL DEFAULT 0
);

-- Suspendo outbound workflow events (design notes, D21 — journaled latest-value
-- publishes over one additive table). Apply this migration after
-- V1__create_step_journal.sql before using WorkflowContext.publishEvent or
-- Suspendo.pollEvent; the module ships it as a resource and never auto-migrates.
--
-- One row per (workflow_id, event_name): the PRIMARY KEY is the upsert target
-- (latest write wins — a re-published name overwrites payload and published_at
-- in one statement, so a replayed body refreshes its row instead of duplicating),
-- and workflow_id prefixing it makes the PK double as the retention-delete index
-- (D20's children deletes run by workflow_id — no V8-style companion index is
-- needed here, unlike suspendo_signals whose PK starts elsewhere).
--
-- Clock contract (D4/D5): published_at is owned strictly by Postgres — the
-- DEFAULT now() and the upsert both write it; the application never passes a
-- timestamp for it, and Suspendo.pollEvent's `after` bookmark only filters reads.
--
-- A row has no lifecycle: no consumption, no deadline, no first-reader-wins —
-- many readers poll one row until D20 retention prunes it with its run
-- (deleteRunChildren carries the table's one DELETE ... WHERE workflow_id = ?).
--
-- Payloads are stored as jsonb (D13): valid JSON, normalized by Postgres; a
-- published null value stays NULL.

CREATE TABLE IF NOT EXISTS suspendo_workflow_events (
    workflow_id  TEXT        NOT NULL,
    event_name   TEXT        NOT NULL,
    payload      jsonb       NULL,
    published_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workflow_id, event_name)
);
