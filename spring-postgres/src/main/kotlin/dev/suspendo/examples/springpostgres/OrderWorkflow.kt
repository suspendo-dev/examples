package dev.suspendo.examples.springpostgres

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
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import org.slf4j.LoggerFactory
import kotlin.time.Duration

/** Step results journaled as payloads — must be valid JSON (`jsonb` column). */
@Serializable
data class OrderPayload(val orderId: String, val item: String, val quantity: Int)

@Serializable
data class PaymentPayload(val orderId: String, val amount: String, val status: String)

@Serializable
data class NotificationPayload(val orderId: String, val message: String)

/** Name of the workflow's single durable sleep — shared with the host wiring. */
const val REMIND_TIMER_NAME: String = "remind"

/** Outcome of one workflow invocation, as observed by the host. */
enum class RunOutcome { Completed, Yielded, Failed }

/**
 * Host-side runner of the pitch workflow: `fetch → charge → delayUntil("remind") → notify`.
 * Identical in shape to `ktor-postgres` for parity across frameworks.
 */
class OrderWorkflowRunner(
    private val journal: Journal,
    private val remindDelay: Duration,
    private val stepDelay: Duration,
) {
    private val log = LoggerFactory.getLogger(OrderWorkflowRunner::class.java)
    private val json = Json
    private val stepNames = listOf("fetch", "charge", "notify")

    suspend fun hasJournalState(orderId: String): Boolean {
        val workflowId = WorkflowId(orderId)
        return stepNames.any { journal.lookup(StepRef(workflowId, it)) != null }
    }

    suspend fun run(orderId: String): RunOutcome {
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

    private suspend fun WorkflowContext.orderWorkflow(orderId: String) {
        step<OrderPayload>("fetch") {
            log.info("workflow {}: step 'fetch' started", workflowId)
            delay(stepDelay)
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
