package dev.suspendo.examples.ktorpostgres

import dev.suspendo.core.Backoff
import dev.suspendo.core.Journal
import dev.suspendo.core.StepOutcome
import dev.suspendo.core.StepRef
import dev.suspendo.core.StepRetriesExhaustedException
import dev.suspendo.core.Suspendo
import dev.suspendo.core.WorkflowContext
import dev.suspendo.core.WorkflowId
import dev.suspendo.core.WorkflowYieldedException
import kotlinx.coroutines.delay
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import org.slf4j.LoggerFactory
import kotlin.time.Duration

/** Step results journaled as payloads — must be valid JSON (`jsonb` column). */
@Serializable
public data class OrderPayload(
    public val orderId: String,
    public val item: String,
    public val quantity: Int,
)

@Serializable
public data class PaymentPayload(
    public val orderId: String,
    public val amount: String,
    public val status: String,
)

@Serializable
public data class NotificationPayload(
    public val orderId: String,
    public val message: String,
)

/** Name of the workflow's single durable sleep — shared with the host wiring. */
public const val REMIND_TIMER_NAME: String = "remind"

/** Outcome of one workflow invocation, as observed by the host. */
public enum class RunOutcome {
    /** Every step ran or was skipped — the run reached the end of the body. */
    Completed,

    /** The run stopped at a durable sleep — the timer poller resumes it when due. */
    Yielded,

    /** A step failed on every permitted retry — replay the same id to re-execute it. */
    Failed,
}

/**
 * Host-side runner of the pitch workflow: `fetch → charge → remind → notify`.
 *
 * Every `run` call performs one engine invocation of [Suspendo.workflow].
 * The engine owns durability — completed steps are skipped by the journal,
 * unfinished ones re-execute — so crashing anywhere and re-running [run]
 * with the same order id resumes the workflow (this is what a restart of the
 * app does for the demo order).
 */
public class OrderWorkflowRunner(
    private val journal: Journal,
    private val remindDelay: Duration,
    private val stepDelay: Duration,
) {

    private val log = LoggerFactory.getLogger(OrderWorkflowRunner::class.java)

    private val json = Json

    /** Journal-recorded step names, in body order — used to report skips on replay. */
    private val stepNames = listOf("fetch", "charge", "notify")

    /**
     * Whether any step of [orderId] has a journal row (COMPLETED, FAILED, or
     * RUNNING): a run the recovery loops own, as opposed to a run never
     * started. Does not consider timers.
     */
    public suspend fun hasJournalState(orderId: String): Boolean {
        val workflowId = WorkflowId(orderId)
        return stepNames.any { journal.lookup(StepRef(workflowId, it)) != null }
    }

    /**
     * Runs one invocation of the order workflow. Returns [RunOutcome.Yielded]
     * when the run reaches its durable sleep — a [WorkflowYieldedException]
     * at the invocation boundary is the expected control flow, not an error.
     */
    public suspend fun run(orderId: String): RunOutcome {
        val workflowId = WorkflowId(orderId)
        reportJournalState(workflowId)
        return try {
            Suspendo.workflow(workflowId, journal) { orderWorkflow(orderId) }
            log.info("workflow {}: COMPLETED — end of body reached", workflowId)
            RunOutcome.Completed
        } catch (e: WorkflowYieldedException) {
            log.info(
                "workflow {}: YIELDED at durable sleep '{}' — nothing is parked, the timer poller resumes this run",
                workflowId,
                e.timer?.name,
            )
            RunOutcome.Yielded
        } catch (e: StepRetriesExhaustedException) {
            log.error(
                "workflow {}: FAILED — step '{}' exhausted {} attempts; replaying the same id re-executes it",
                workflowId,
                e.stepName,
                e.attempts,
            )
            RunOutcome.Failed
        }
    }

    /**
     * Reads the journal before the invocation so replays say explicitly which
     * steps the engine will skip — the log lines the crash story leans on.
     */
    private suspend fun reportJournalState(workflowId: WorkflowId) {
        val recorded = stepNames.mapNotNull { name ->
            journal.lookup(StepRef(workflowId, name))?.let { name to it }
        }
        if (recorded.isEmpty()) {
            log.info("workflow {}: first run — nothing journaled yet", workflowId)
            return
        }
        recorded.forEach { (name, outcome) ->
            when (outcome) {
                is StepOutcome.Completed ->
                    log.info("workflow {}: step '{}' already COMPLETED in the journal — replay skips it", workflowId, name)
                is StepOutcome.Failed ->
                    log.info("workflow {}: step '{}' FAILED on attempt {} — replay re-executes it", workflowId, name, outcome.attempt)
            }
        }
    }

    /** The pitch workflow body. Steps run sequentially (M1 execution model). */
    private suspend fun WorkflowContext.orderWorkflow(orderId: String) {
        val order = step<OrderPayload>("fetch") {
            log.info("workflow {}: step 'fetch' started", workflowId)
            delay(stepDelay) // simulated work — gives the demo a window to kill the process mid-step
            OrderPayload(orderId, item = "suspendo-tshirt", quantity = 1).also {
                log.info("workflow {}: step 'fetch' completed", workflowId)
            }
        }
        val payment = step<PaymentPayload>("charge", retry = Backoff.exponential()) {
            log.info("workflow {}: step 'charge' started (retry = exponential backoff)", workflowId)
            delay(stepDelay)
            PaymentPayload(orderId, amount = "42.00", status = "captured").also {
                log.info("workflow {}: step 'charge' completed", workflowId)
            }
        }
        log.info("workflow {}: entering durable sleep '{}' for {}", workflowId, REMIND_TIMER_NAME, remindDelay)
        delayUntil(REMIND_TIMER_NAME, remindDelay)
        step<NotificationPayload>("notify") {
            log.info("workflow {}: step 'notify' started (after the durable sleep)", workflowId)
            // `payment` is the decoded step result; the message embeds its JSON exactly as journaled.
            NotificationPayload(orderId, message = "paid: ${json.encodeToString(payment)}").also {
                log.info("workflow {}: step 'notify' completed", workflowId)
            }
        }
    }
}
