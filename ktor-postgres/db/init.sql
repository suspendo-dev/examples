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
