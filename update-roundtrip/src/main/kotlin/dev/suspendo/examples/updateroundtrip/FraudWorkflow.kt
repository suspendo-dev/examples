package dev.suspendo.examples.updateroundtrip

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

/** The question an external fraud service answers: approve the order or reject it. */
@Serializable
public data class FraudAnswer(public val approved: Boolean, public val reviewer: String, public val reason: String)

/** The durable reply the workflow journals via [WorkflowContext.replyUpdate] — what the producer's `UpdateHandle.reply` resolves to. */
@Serializable
public data class FraudDecision(
    public val orderId: String,
    public val approved: Boolean,
    public val outcome: String,
    public val message: String,
)

@Serializable
public data class OrderAssessment(public val orderId: String, public val item: String, public val riskScore: Int)

/** Wait name (and, by the default, update name) of the durable fraud-check update. */
public const val FRAUD_WAIT_NAME: String = "fraud-answer"

public enum class RunOutcome { Completed, Yielded, Failed }

/**
 * Host-side runner for the update round-trip workflow:
 * `risk-check → awaitUpdateOrNull<FraudAnswer>("fraud-answer", deadline) → replyUpdate(decision) → approved ? ship : reject`.
 */
public class FraudWorkflowRunner(
    private val journal: PostgresJournal,
    private val fraudDeadline: Duration,
    private val stepDelay: Duration,
) {
    private val log = LoggerFactory.getLogger(FraudWorkflowRunner::class.java)
    private val json = Json
    private val stepNames = listOf("risk-check", "ship", "reject")

    public suspend fun hasJournalState(orderId: String): Boolean {
        val workflowId = WorkflowId(orderId)
        return stepNames.any { journal.lookup(StepRef(workflowId, it)) != null }
    }

    public suspend fun run(orderId: String): RunOutcome {
        val workflowId = WorkflowId(orderId)
        reportJournalState(workflowId)
        return try {
            Suspendo.workflow(workflowId, journal) { fraudWorkflow(orderId) }
            // Finalize suspendo_workflows to COMPLETED so late sendUpdate calls get WorkflowAlreadyTerminal.
            journal.markWorkflowCompleted(workflowId)
            log.info("workflow {}: COMPLETED — end of body reached", workflowId)
            RunOutcome.Completed
        } catch (e: WorkflowYieldedException) {
            when (val reason = e.reason) {
                is YieldReason.Signal -> log.info(
                    "workflow {}: YIELDED awaiting update '{}' — nothing is parked, SignalPoller resumes this run",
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

    private suspend fun WorkflowContext.fraudWorkflow(orderId: String) {
        step("risk-check") {
            log.info("workflow {}: step 'risk-check' started", workflowId)
            delay(stepDelay)
            json.encodeToString(OrderAssessment(orderId, item = "big-ticket-gadget", riskScore = 41))
                .also { log.info("workflow {}: step 'risk-check' completed", workflowId) }
        }
        log.info("workflow {}: awaiting update '{}' (deadline {})", workflowId, FRAUD_WAIT_NAME, fraudDeadline)
        val answer = awaitUpdateOrNull<FraudAnswer>(FRAUD_WAIT_NAME, fraudDeadline)
        if (answer == null) {
            log.info("workflow {}: fraud deadline expired — journaling reject without a reply", workflowId)
            step("reject") {
                log.info("workflow {}: step 'reject' started (fraud deadline expired)", workflowId)
                json.encodeToString(FraudDecision(orderId, approved = false, outcome = "reject", message = "fraud answer deadline expired"))
                    .also { log.info("workflow {}: step 'reject' completed", workflowId) }
            }
            return
        }
        // The answer is consumed — journal the durable reply the producer's UpdateHandle polls for.
        val decision = FraudDecision(
            orderId = orderId,
            approved = answer.approved,
            outcome = if (answer.approved) "ship" else "reject",
            message = "reviewer=${answer.reviewer} reason=${answer.reason}",
        )
        replyUpdate(FRAUD_WAIT_NAME, decision)
        log.info(
            "workflow {}: update '{}' consumed (approved={}) — reply journaled, producer's UpdateHandle.reply resolves",
            workflowId, FRAUD_WAIT_NAME, answer.approved,
        )
        if (answer.approved) {
            step("ship") {
                log.info("workflow {}: step 'ship' started (approved by {})", workflowId, answer.reviewer)
                json.encodeToString(FraudDecision(orderId, approved = true, outcome = "ship", message = "on the truck"))
                    .also { log.info("workflow {}: step 'ship' completed", workflowId) }
            }
        } else {
            step("reject") {
                log.info("workflow {}: step 'reject' started (rejected by {})", workflowId, answer.reviewer)
                json.encodeToString(FraudDecision(orderId, approved = false, outcome = "reject", message = "rejected: ${answer.reason}"))
                    .also { log.info("workflow {}: step 'reject' completed", workflowId) }
            }
        }
    }
}
