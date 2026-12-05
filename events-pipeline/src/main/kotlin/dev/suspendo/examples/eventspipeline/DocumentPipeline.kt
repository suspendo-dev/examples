package dev.suspendo.examples.eventspipeline

import dev.suspendo.core.StepOutcome
import dev.suspendo.core.StepRef
import dev.suspendo.core.StepRetriesExhaustedException
import dev.suspendo.core.Suspendo
import dev.suspendo.core.WorkflowContext
import dev.suspendo.core.WorkflowId
import dev.suspendo.postgres.PostgresJournal
import kotlinx.coroutines.delay
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import org.slf4j.LoggerFactory
import kotlin.time.Duration

/** The journaled stages of the document pipeline, executed in order. */
public val PIPELINE_STAGES: List<String> = listOf("download", "extract-text", "translate", "index", "render")

/** Name of the outbound progress event — re-published after every stage (D21: latest write wins). */
public const val PROGRESS_EVENT: String = "progress"

/** Name of the outbound result event — published once, when the pipeline finishes. */
public const val RESULT_EVENT: String = "result-url"

public enum class RunOutcome { Completed, Failed }

/** The payload journaled with each completed stage (jsonb — step payloads are JSON, D13). */
@Serializable
public data class StageReport(public val documentId: String, public val stage: String)

/**
 * Host-side runner for the document pipeline:
 * `download → extract-text → translate → index → render`, publishing
 * `publishEvent<Int>("progress", k)` after each stage and a final
 * `publishEvent("result-url", url)` — the D21 caller-facing surface an HTTP
 * poller reads with `Suspendo.pollEvent` without ever yielding the workflow.
 */
public class DocumentPipelineRunner(
    private val journal: PostgresJournal,
    private val stageDelay: Duration,
) {
    private val log = LoggerFactory.getLogger(DocumentPipelineRunner::class.java)
    private val json = Json

    public suspend fun hasJournalState(documentId: String): Boolean {
        val workflowId = WorkflowId(documentId)
        return PIPELINE_STAGES.any { journal.lookup(StepRef(workflowId, it)) != null }
    }

    public suspend fun run(documentId: String): RunOutcome {
        val workflowId = WorkflowId(documentId)
        reportJournalState(workflowId)
        return try {
            Suspendo.workflow(workflowId, journal) { documentWorkflow(documentId) }
            // Finalize suspendo_workflows to COMPLETED so the run reads as terminal.
            journal.markWorkflowCompleted(workflowId)
            log.info("workflow {}: COMPLETED — end of body reached", workflowId)
            RunOutcome.Completed
        } catch (e: StepRetriesExhaustedException) {
            log.error("workflow {}: FAILED — stage '{}' exhausted {} attempts", workflowId, e.stepName, e.attempts)
            RunOutcome.Failed
        }
    }

    private suspend fun reportJournalState(workflowId: WorkflowId) {
        val recorded = PIPELINE_STAGES.mapNotNull { name -> journal.lookup(StepRef(workflowId, name))?.let { name to it } }
        if (recorded.isEmpty()) {
            log.info("workflow {}: first run — nothing journaled yet", workflowId)
            return
        }
        recorded.forEach { (name, outcome) ->
            when (outcome) {
                is StepOutcome.Completed ->
                    log.info("workflow {}: stage '{}' already COMPLETED in the journal — replay skips it", workflowId, name)
                is StepOutcome.Failed ->
                    log.info("workflow {}: stage '{}' FAILED on attempt {} — replay re-executes it", workflowId, name, outcome.attempt)
            }
        }
    }

    private suspend fun WorkflowContext.documentWorkflow(documentId: String) {
        PIPELINE_STAGES.forEachIndexed { index, stage ->
            step(stage) {
                log.info("workflow {}: stage '{}' started", workflowId, stage)
                delay(stageDelay)
                log.info("workflow {}: stage '{}' completed", workflowId, stage)
                json.encodeToString(StageReport(documentId, stage))
            }
            // D21 progress overwrite shape: the same event name re-published after
            // every stage refreshes its one row — never a duplicate (PK upsert).
            publishEvent(PROGRESS_EVENT, index + 1)
            log.info("workflow {}: published event '{}' = {} of {}", workflowId, PROGRESS_EVENT, index + 1, PIPELINE_STAGES.size)
        }
        val resultUrl = "https://docs.example.com/$documentId"
        publishEvent(RESULT_EVENT, resultUrl)
        log.info("workflow {}: published event '{}' = {}", workflowId, RESULT_EVENT, resultUrl)
    }
}
