package dev.suspendo.examples.approvalgate

import dev.suspendo.core.Backoff
import dev.suspendo.core.StepOutcome
import dev.suspendo.core.StepRef
import dev.suspendo.core.StepRetriesExhaustedException
import dev.suspendo.core.Suspendo
import dev.suspendo.core.WorkflowContext
import dev.suspendo.core.WorkflowId
import dev.suspendo.core.WorkflowYieldedException
import dev.suspendo.core.YieldReason
import dev.suspendo.postgres.PostgresJournal
import kotlinx.coroutines.delay
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import org.slf4j.LoggerFactory
import kotlin.time.Duration

@Serializable
public data class OrderPayload(public val orderId: String, public val item: String, public val quantity: Int)

@Serializable
public data class PaymentPayload(public val orderId: String, public val amount: String, public val status: String)

@Serializable
public data class NotificationPayload(public val orderId: String, public val message: String)

public const val APPROVAL_SIGNAL_NAME: String = "approved"

public enum class RunOutcome { Completed, Yielded, Failed }

/**
 * Host-side runner for the human-in-the-loop order workflow:
 * `fetch → charge → awaitSignalOrNull<Boolean>("approved", deadline) → approved ? notify : notifyRejection`.
 */
public class ApprovalWorkflowRunner(
    private val journal: PostgresJournal,
    private val approvalDeadline: Duration,
    private val stepDelay: Duration,
) {
    private val log = LoggerFactory.getLogger(ApprovalWorkflowRunner::class.java)
    private val json = Json
    private val stepNames = listOf("fetch", "charge", "notify", "notifyRejection")

    public suspend fun hasJournalState(orderId: String): Boolean {
        val workflowId = WorkflowId(orderId)
        return stepNames.any { journal.lookup(StepRef(workflowId, it)) != null }
    }

    public suspend fun run(orderId: String): RunOutcome {
        val workflowId = WorkflowId(orderId)
        reportJournalState(workflowId)
        return try {
            Suspendo.workflow(workflowId, journal) { approvalWorkflow(orderId) }
            // Finalize suspendo_workflows to COMPLETED so late sendSignal calls get WorkflowAlreadyTerminal.
            journal.markWorkflowCompleted(workflowId)
            log.info("workflow {}: COMPLETED — end of body reached", workflowId)
            RunOutcome.Completed
        } catch (e: WorkflowYieldedException) {
            when (val reason = e.reason) {
                is YieldReason.Signal -> log.info(
                    "workflow {}: YIELDED awaiting signal '{}' — nothing is parked, SignalPoller resumes this run",
                    workflowId,
                    reason.signalName,
                )
                is YieldReason.Timer -> log.info("workflow {}: YIELDED at timer '{}'", workflowId, reason.timer.name)
            }
            RunOutcome.Yielded
        } catch (e: StepRetriesExhaustedException) {
            log.error("workflow {}: FAILED — step '{}' exhausted {} attempts", workflowId, e.stepName, e.attempts)
            RunOutcome.Failed
        }
    }

    private suspend fun reportJournalState(workflowId: WorkflowId) {
        val recorded = stepNames.mapNotNull { name -> journal.lookup(StepRef(workflowId, name))?.let { name to it } }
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

    private suspend fun WorkflowContext.approvalWorkflow(orderId: String) {
        step<OrderPayload>("fetch") {
            log.info("workflow {}: step 'fetch' started", workflowId)
            delay(stepDelay)
            OrderPayload(orderId, item = "suspendo-tshirt", quantity = 1)
                .also { log.info("workflow {}: step 'fetch' completed", workflowId) }
        }
        val payment = step<PaymentPayload>("charge", retry = Backoff.exponential()) {
            log.info("workflow {}: step 'charge' started (retry = exponential backoff)", workflowId)
            delay(stepDelay)
            PaymentPayload(orderId, amount = "42.00", status = "captured")
                .also { log.info("workflow {}: step 'charge' completed", workflowId) }
        }
        log.info("workflow {}: awaiting signal '{}' (deadline {})", workflowId, APPROVAL_SIGNAL_NAME, approvalDeadline)
        val approved = awaitSignalOrNull<Boolean>(APPROVAL_SIGNAL_NAME, approvalDeadline)
        if (approved == true) {
            step<NotificationPayload>("notify") {
                log.info("workflow {}: step 'notify' started (approved)", workflowId)
                // `payment` is the decoded step result; the message embeds its JSON exactly as journaled.
                NotificationPayload(orderId, message = "approved and paid: ${json.encodeToString(payment)}")
                    .also { log.info("workflow {}: step 'notify' completed", workflowId) }
            }
        } else {
            val reason = if (approved == null) "approval deadline expired" else "rejected by reviewer"
            step<NotificationPayload>("notifyRejection") {
                log.info("workflow {}: step 'notifyRejection' started ({})", workflowId, reason)
                NotificationPayload(orderId, message = "order rejected ($reason)")
                    .also { log.info("workflow {}: step 'notifyRejection' completed", workflowId) }
            }
        }
    }
}
