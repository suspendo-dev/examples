package dev.suspendo.examples.queueworker

import dev.suspendo.core.EnqueueResult
import dev.suspendo.core.QueuePoller
import dev.suspendo.core.StepOutcome
import dev.suspendo.core.StepRef
import dev.suspendo.core.Suspendo
import dev.suspendo.postgres.PostgresJournal
import dev.suspendo.postgres.WorkerId
import io.ktor.http.HttpStatusCode
import io.ktor.server.application.Application
import io.ktor.server.application.ApplicationStarted
import io.ktor.server.application.ApplicationStopping
import io.ktor.server.application.log
import io.ktor.server.engine.embeddedServer
import io.ktor.server.netty.Netty
import io.ktor.server.response.respondText
import io.ktor.server.routing.get
import io.ktor.server.routing.post
import io.ktor.server.routing.routing
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import org.postgresql.ds.PGSimpleDataSource
import org.slf4j.LoggerFactory
import kotlin.time.Duration
import kotlin.time.toJavaDuration

/**
 * All knobs of the demo, read from the environment once at startup.
 * Durations accept `kotlin.time` syntax: `30s`, `5s`, `500ms`.
 */
public data class AppConfig(
    public val dbUrl: String,
    public val dbUser: String,
    public val dbPassword: String,
    /** Simulated compute inside the `work` step — wide enough to kill the app mid-job. */
    public val jobDelay: Duration,
    /** How often the queue poller scans for claimable items. */
    public val pollInterval: Duration,
    /** How long a claimed item's lease is held before a crash orphan becomes re-adoptable (D5/D18). */
    public val leaseDuration: Duration,
    /** Cap on concurrently RUNNING items of the queue — the per-queue lease gate (D18). */
    public val maxConcurrency: Int,
    public val httpPort: Int,
) {
    public companion object {
        public fun fromEnv(env: Map<String, String> = System.getenv()): AppConfig = AppConfig(
            dbUrl = env.getOrElse("SUSPENDO_DB_URL") { "jdbc:postgresql://localhost:5432/suspendo" },
            dbUser = env.getOrElse("SUSPENDO_DB_USER") { "suspendo" },
            dbPassword = env.getOrElse("SUSPENDO_DB_PASSWORD") { "suspendo" },
            jobDelay = env.parseDuration("SUSPENDO_JOB_DELAY", default = "5s"),
            pollInterval = env.parseDuration("SUSPENDO_POLL_INTERVAL", default = "1s"),
            leaseDuration = env.parseDuration("SUSPENDO_LEASE_DURATION", default = "30s"),
            maxConcurrency = env.getOrElse("SUSPENDO_MAX_CONCURRENCY") { "2" }.toInt(),
            httpPort = env.getOrElse("PORT") { "8080" }.toInt(),
        )

        private fun Map<String, String>.parseDuration(name: String, default: String): Duration =
            Duration.parse(getOrElse(name) { default })
    }
}

private fun postgresDataSource(config: AppConfig): PGSimpleDataSource = PGSimpleDataSource().apply {
    setURL(config.dbUrl)
    user = config.dbUser
    password = config.dbPassword
}

public fun main() {
    val config = AppConfig.fromEnv()
    val log = LoggerFactory.getLogger("queue-worker")
    log.info("connecting to {} as {}", config.dbUrl, config.dbUser)
    val journal = PostgresJournal(postgresDataSource(config), WorkerId.random(), config.leaseDuration)
    embeddedServer(Netty, port = config.httpPort) {
        queueWorkerModule(config, journal = journal)
    }.start(wait = true)
}

/**
 * One Ktor app, two roles: the HTTP producer (POST /jobs/{id} → `Suspendo.enqueue`
 * with the path id as the deduplication key) and the embedded consumer (a
 * [QueuePoller] draining the `jobs` queue in the background, executing every
 * claimed item as a durable workflow under `queue:jobs:<itemId>`).
 * GET /jobs/{id} reports the item's queue status and its workflow's journaled steps.
 */
public fun Application.queueWorkerModule(config: AppConfig, journal: PostgresJournal) {
    // Scope owned by the app: the queue poller and every consumer workflow it
    // executes. Cancelling it is safe by the journal protocol — a cancelled
    // workflow leaves its item RUNNING with a lease, so after a restart the
    // poller re-adopts it once the lease expires and the journal replays it.
    val workerScope = CoroutineScope(SupervisorJob() + CoroutineName("suspendo-queue-worker"))

    monitor.subscribe(ApplicationStopping) {
        log.info("server stopping — cancelling the queue poller (in-flight items stay leased, then re-adopt)")
        workerScope.cancel()
    }

    monitor.subscribe(ApplicationStarted) {
        val poller = QueuePoller(
            journal = journal,
            queues = listOf(jobsQueueSpec(config.maxConcurrency, config.jobDelay)),
            workerId = "queue-worker-${journal.workerId.value}",
            leaseDuration = config.leaseDuration.toJavaDuration(),
            scanInterval = config.pollInterval.toJavaDuration(),
        )
        poller.start(workerScope)
        log.info(
            "queue poller started — queue '{}' maxConcurrency {} (lease {}, scan {})",
            JOBS_QUEUE_NAME,
            config.maxConcurrency,
            config.leaseDuration,
            config.pollInterval,
        )
    }

    routing {
        get("/health") {
            call.respondText("ok")
        }
        post("/jobs/{id}") {
            val id = checkNotNull(call.parameters["id"])
            val kind = call.request.queryParameters["kind"] ?: "demo"
            // The path id doubles as the deduplication key: re-POSTing the same
            // id never inserts a second item (D18 producer deduplication).
            when (val result = Suspendo.enqueue(journal, JOBS_QUEUE_NAME, JobPayload(id, kind), deduplicationKey = id)) {
                is EnqueueResult.Accepted ->
                    call.respondText(
                        "Accepted(itemId=${result.itemId}, workflow=${result.workflowId.value}) " +
                            "— job '$id' enqueued, watch the logs",
                        status = HttpStatusCode.Accepted,
                    )
                is EnqueueResult.Duplicate ->
                    call.respondText(
                        "Duplicate(itemId=${result.itemId}, workflow=${result.workflowId.value}) " +
                            "— job '$id' was already enqueued; no second item was inserted",
                        status = HttpStatusCode.OK,
                    )
            }
        }
        get("/jobs/{id}") {
            val id = checkNotNull(call.parameters["id"])
            val item = journal.listQueueItems(JOBS_QUEUE_NAME).firstOrNull { it.deduplicationKey == id }
            if (item == null) {
                call.respondText("no queue item for id '$id'", status = HttpStatusCode.NotFound)
            } else {
                val renderedSteps = StringBuilder()
                JOB_STEP_NAMES.forEachIndexed { index, name ->
                    if (index > 0) renderedSteps.append(' ')
                    renderedSteps.append(
                        when (journal.lookup(StepRef(item.workflowId, name))) {
                            is StepOutcome.Completed -> "$name=COMPLETED"
                            is StepOutcome.Failed -> "$name=FAILED"
                            null -> "$name=-" // no recorded outcome yet (not started, or still RUNNING)
                        },
                    )
                }
                call.respondText(
                    "job=$id item=${item.itemId} workflow=${item.workflowId.value} " +
                        "queueStatus=${item.status} steps: $renderedSteps",
                )
            }
        }
    }
}
