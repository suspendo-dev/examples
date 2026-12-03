package dev.suspendo.examples.queueworker

import dev.suspendo.core.QueueSpec
import kotlinx.coroutines.delay
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import org.slf4j.LoggerFactory
import kotlin.time.Duration

/** Name of the single durable queue this app consumes — shared with the host wiring. */
public const val JOBS_QUEUE_NAME: String = "jobs"

/** Journaled step names of the consumer workflow, in body order — used by GET /jobs/{id}. */
public val JOB_STEP_NAMES: List<String> = listOf("work", "report")

/** The queue item payload, serialized with the D7 `JsonStepCodec` into the `payload` jsonb column. */
@Serializable
public data class JobPayload(public val jobId: String, public val kind: String)

/** Result of the simulated compute, journaled as the `work` step payload. */
@Serializable
public data class WorkResult(public val jobId: String, public val kind: String, public val computeMs: Long)

/** Result of the reporting step, journaled as the `report` step payload. */
@Serializable
public data class ReportResult(public val jobId: String, public val message: String)

private val log = LoggerFactory.getLogger("queue-worker")
private val json = Json

/**
 * The consumer side of the example: a code-declared [QueueSpec] (design notes, D18).
 *
 * Every claimed queue item runs as a normal durable workflow under the
 * deterministic id `queue:jobs:<itemId>`: `work` (simulated compute — the
 * kill window of the demo) then `report`. A replay after a crash skips
 * completed steps from the journal and re-executes only the interrupted one,
 * and [dev.suspendo.core.QueuePoller] marks the item COMPLETED exactly once.
 */
public fun jobsQueueSpec(maxConcurrency: Int, jobDelay: Duration): QueueSpec<JobPayload> = QueueSpec(
    name = JOBS_QUEUE_NAME,
    maxConcurrency = maxConcurrency,
) { payload ->
    log.info("job '{}' ({}): claimed — consumer workflow starts", payload.jobId, workflowId)
    val result = step("work") {
        log.info(
            "job '{}' ({}): step 'work' started ({} of simulated compute)",
            payload.jobId,
            workflowId,
            jobDelay,
        )
        delay(jobDelay) // simulated work — gives the demo a window to kill the process mid-job
        json.encodeToString(WorkResult(payload.jobId, payload.kind, jobDelay.inWholeMilliseconds))
            .also { log.info("job '{}' ({}): step 'work' finished", payload.jobId, workflowId) }
    }
    step("report") {
        log.info("job '{}' ({}): step 'report' started (work result journaled)", payload.jobId, workflowId)
        json.encodeToString(ReportResult(payload.jobId, "processed kind='${payload.kind}' work=$result"))
            .also { log.info("job '{}' ({}): step 'report' finished — item completes", payload.jobId, workflowId) }
    }
}
