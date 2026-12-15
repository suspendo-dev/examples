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
 * [maxLaunchesPerSecond] opts the queue into the D22 dispatch rate limit:
 * [dev.suspendo.core.QueuePoller] claims at most that many items per trailing
 * one-second window (judged on the database clock inside the claim
 * transaction — global across workers, restart-proof); `null` keeps dispatch
 * unlimited. The cap only becomes the visible pacer when executions are short,
 * so `kind = "fast"` jobs run [fastJobDelay] of simulated compute instead of
 * [jobDelay] — the burst in the README's rate-limit section drains at one
 * launch per second with every concurrency slot free.
 *
 * Every claimed queue item runs as a normal durable workflow under the
 * deterministic id `queue:jobs:<itemId>`: `work` (simulated compute — the
 * kill window of the demo) then `report`. A replay after a crash skips
 * completed steps from the journal and re-executes only the interrupted one,
 * and [dev.suspendo.core.QueuePoller] marks the item COMPLETED exactly once.
 */
public fun jobsQueueSpec(
    maxConcurrency: Int,
    jobDelay: Duration,
    maxLaunchesPerSecond: Int? = null,
    fastJobDelay: Duration = Duration.ZERO,
): QueueSpec<JobPayload> = QueueSpec(
    name = JOBS_QUEUE_NAME,
    maxConcurrency = maxConcurrency,
    maxLaunchesPerSecond = maxLaunchesPerSecond,
) { payload ->
    log.info("job '{}' ({}): claimed — consumer workflow starts", payload.jobId, workflowId)
    val computeDelay = if (payload.kind == "fast") fastJobDelay else jobDelay
    val result = step<WorkResult>("work") {
        log.info(
            "job '{}' ({}): step 'work' started ({} of simulated compute)",
            payload.jobId,
            workflowId,
            computeDelay,
        )
        delay(computeDelay) // simulated work — gives the demo a window to kill the process mid-job
        WorkResult(payload.jobId, payload.kind, computeDelay.inWholeMilliseconds)
            .also { log.info("job '{}' ({}): step 'work' finished", payload.jobId, workflowId) }
    }
    step<ReportResult>("report") {
        log.info("job '{}' ({}): step 'report' started (work result journaled)", payload.jobId, workflowId)
        // `result` is the decoded 'work' step result; the message embeds its JSON exactly as journaled.
        ReportResult(payload.jobId, "processed kind='${payload.kind}' work=${json.encodeToString(result)}")
            .also { log.info("job '{}' ({}): step 'report' finished — item completes", payload.jobId, workflowId) }
    }
}
