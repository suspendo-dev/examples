package dev.suspendo.examples.sqlitequickstart

import dev.suspendo.core.Backoff
import dev.suspendo.core.Clock
import dev.suspendo.core.Journal
import dev.suspendo.core.StepOutcome
import dev.suspendo.core.StepRef
import dev.suspendo.core.Suspendo
import dev.suspendo.core.TimerPoller
import dev.suspendo.core.TimerRef
import dev.suspendo.core.TimerStatus
import dev.suspendo.core.WorkflowId
import dev.suspendo.core.WorkflowYieldedException
import dev.suspendo.sqlite.SqliteJournal
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Paths
import java.util.concurrent.atomic.AtomicInteger
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.toJavaDuration

public const val REMINDER_TIMER: String = "reminder"

public enum class RunOutcome { Completed, Yielded }

/**
 * Minimal durable workflow:
 * `prepare -> flakyStep (fails once, succeeds on retry) -> delayUntil("reminder", 3s) -> notify`.
 */
public class QuickstartWorkflow(
    private val journal: Journal,
    private val reminderDelay: Duration = 3.seconds,
    private val stepDelay: Duration = 1.seconds,
    private val retryBase: Duration = 500.milliseconds,
) {
    private val log = LoggerFactory.getLogger("sqlite-quickstart")
    private val stepNames = listOf("prepare", "flakyStep", "notify")
    internal val flakyAttempts = AtomicInteger(0)

    public suspend fun run(workflowId: WorkflowId): RunOutcome {
        reportJournalState(workflowId)
        return try {
            Suspendo.workflow(workflowId, journal) {
                val prepared = step("prepare") {
                    log.info("[{}] step 'prepare' started", workflowId)
                    delay(stepDelay)
                    "prepared:$workflowId".also { log.info("[{}] step 'prepare' completed", workflowId) }
                }
                val processed = step("flakyStep", retry = Backoff.exponential(maxAttempts = 3, base = retryBase)) {
                    val attempt = flakyAttempts.incrementAndGet()
                    log.info("[{}] step 'flakyStep' started (attempt {})", workflowId, attempt)
                    if (attempt == 1) {
                        log.warn("[{}] step 'flakyStep' failed on attempt 1 — Suspendo will retry", workflowId)
                        error("transient upstream failure")
                    }
                    delay(stepDelay)
                    "processed:$prepared".also {
                        log.info("[{}] step 'flakyStep' completed (attempt {})", workflowId, attempt)
                    }
                }
                if (journal.lookupTimer(TimerRef(workflowId, REMINDER_TIMER)) == null) {
                    log.info("[{}] entering durable sleep '{}' for {}", workflowId, REMINDER_TIMER, reminderDelay)
                }
                delayUntil(REMINDER_TIMER, reminderDelay.toJavaDuration())
                step("notify") {
                    log.info("[{}] step 'notify' started", workflowId)
                    "notified:$processed".also { log.info("[{}] step 'notify' completed", workflowId) }
                }
            }
            log.info("[{}] COMPLETED — end of workflow reached", workflowId)
            RunOutcome.Completed
        } catch (e: WorkflowYieldedException) {
            log.info(
                "[{}] YIELDED at durable sleep '{}' — waiting for TimerPoller (Ctrl+C now to test crash recovery!)",
                workflowId,
                e.timer?.name,
            )
            RunOutcome.Yielded
        }
    }

    private suspend fun reportJournalState(workflowId: WorkflowId) {
        val recorded = stepNames.mapNotNull { name ->
            journal.lookup(StepRef(workflowId, name))?.let { name to it }
        }
        if (recorded.isEmpty()) {
            log.info("[{}] first run — nothing in SQLite journal yet", workflowId)
            return
        }
        recorded.forEach { (name, outcome) ->
            when (outcome) {
                is StepOutcome.Completed ->
                    log.info("[{}] step '{}' already COMPLETED in journal — skipped", workflowId, name)
                is StepOutcome.Failed ->
                    log.info("[{}] step '{}' FAILED on attempt {} — re-executing", workflowId, name, outcome.attempt)
            }
        }
    }
}

public fun main(): Unit = runBlocking {
    val dbLocation = System.getenv("SUSPENDO_DB_PATH") ?: "data/suspendo.db"
    val dbPath = Paths.get(dbLocation).toAbsolutePath()
    Files.createDirectories(dbPath.parent)
    val workflowId = WorkflowId("quickstart-1")
    val log = LoggerFactory.getLogger("sqlite-quickstart")

    SqliteJournal("jdbc:sqlite:$dbPath").use { journal ->
        val workflow = QuickstartWorkflow(journal)
        val timer = journal.lookupTimer(TimerRef(workflowId, REMINDER_TIMER))
        val needsTimer = if (timer != null && timer.status == TimerStatus.SCHEDULED) {
            log.info("[{}] resumed from {} — asleep at '{}' until {}", workflowId, dbLocation, REMINDER_TIMER, timer.dueAt)
            true
        } else {
            workflow.run(workflowId) == RunOutcome.Yielded
        }

        if (needsTimer) {
            val done = CompletableDeferred<Unit>()
            val poller = TimerPoller(
                journal = journal,
                clock = Clock.system,
                scanInterval = 500.milliseconds.toJavaDuration(),
                resume = { due ->
                    log.info("[timer] '{}' due for '{}' — resuming workflow", due.ref.name, due.ref.workflowId)
                    if (workflow.run(due.ref.workflowId) == RunOutcome.Completed) done.complete(Unit)
                },
            ).start(this)
            done.await()
            poller.cancel()
        }

        log.info("[{}] journal persisted at {} (run `rm -rf data` to reset)", workflowId, dbLocation)
    }
}
