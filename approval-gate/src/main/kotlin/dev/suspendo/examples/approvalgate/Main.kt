package dev.suspendo.examples.approvalgate

import dev.suspendo.core.*
import dev.suspendo.core.Suspendo as SuspendoEngine
import dev.suspendo.ktor.Suspendo
import dev.suspendo.ktor.SuspendoDrainResultKey
import dev.suspendo.postgres.PostgresJournal
import dev.suspendo.postgres.WorkerId
import io.ktor.http.HttpStatusCode
import io.ktor.server.application.*
import io.ktor.server.engine.embeddedServer
import io.ktor.server.netty.Netty
import io.ktor.server.response.respondText
import io.ktor.server.routing.get
import io.ktor.server.routing.post
import io.ktor.server.routing.routing
import kotlinx.coroutines.*
import org.postgresql.ds.PGSimpleDataSource
import org.slf4j.LoggerFactory
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds
import kotlin.time.toJavaDuration

/** Demo configuration parsed from environment variables (`24h`, `30s`, `2s`…). */
public data class AppConfig(
    public val dbUrl: String,
    public val dbUser: String,
    public val dbPassword: String,
    public val approvalDeadline: Duration,
    public val stepDelay: Duration,
    public val pollInterval: Duration,
    public val leaseDuration: Duration,
    public val adoptionInterval: Duration,
    public val demoOrderId: String?,
    public val httpPort: Int,
) {
    public companion object {
        public fun fromEnv(env: Map<String, String> = System.getenv()): AppConfig = AppConfig(
            dbUrl = env.getOrElse("SUSPENDO_DB_URL") { "jdbc:postgresql://localhost:5432/suspendo" },
            dbUser = env.getOrElse("SUSPENDO_DB_USER") { "suspendo" },
            dbPassword = env.getOrElse("SUSPENDO_DB_PASSWORD") { "suspendo" },
            approvalDeadline = Duration.parse(env.getOrElse("SUSPENDO_APPROVAL_DEADLINE") { "24h" }),
            stepDelay = Duration.parse(env.getOrElse("SUSPENDO_STEP_DELAY") { "2s" }),
            pollInterval = Duration.parse(env.getOrElse("SUSPENDO_POLL_INTERVAL") { "1s" }),
            leaseDuration = Duration.parse(env.getOrElse("SUSPENDO_LEASE_DURATION") { "30s" }),
            adoptionInterval = Duration.parse(env.getOrElse("SUSPENDO_ADOPTION_INTERVAL") { "1s" }),
            demoOrderId = env.getOrElse("SUSPENDO_DEMO_ORDER_ID") { "demo-1" }.ifBlank { null },
            httpPort = env.getOrElse("PORT") { "8080" }.toInt(),
        )
    }
}

public fun main() {
    val config = AppConfig.fromEnv()
    LoggerFactory.getLogger("approval-gate").info("connecting to {} as {}", config.dbUrl, config.dbUser)
    val dataSource = PGSimpleDataSource().apply {
        setURL(config.dbUrl); user = config.dbUser; password = config.dbPassword
    }
    val journal = PostgresJournal(dataSource, WorkerId.random(), config.leaseDuration)
    val runner = ApprovalWorkflowRunner(journal, config.approvalDeadline, config.stepDelay)
    embeddedServer(Netty, port = config.httpPort) {
        approvalGateModule(config, journal = journal, runner = runner)
    }.start(wait = true)
}

public fun Application.approvalGateModule(
    config: AppConfig,
    journal: PostgresJournal,
    runner: ApprovalWorkflowRunner,
) {
    val scope = CoroutineScope(SupervisorJob() + CoroutineName("suspendo-approval-gate"))

    monitor.subscribe(ApplicationStopping) { log.info("server stopping — Suspendo workers drain first") }
    install(Suspendo) { this.journal = journal; workers = 4; drainTimeout = 10.seconds }
    monitor.subscribe(ApplicationStopping) {
        scope.cancel()
        log.info("adoption worker and signal poller stopped — workers drained: {}", attributes[SuspendoDrainResultKey])
    }
    monitor.subscribe(ApplicationStopped) { log.info("server stopped") }

    monitor.subscribe(ApplicationStarted) {
        startAdoptionWorker(scope, config, journal, runner)
        SignalPoller(journal, Clock.system, config.pollInterval.toJavaDuration()) { wait ->
            scope.launch {
                log.info("signal poller: wait '{}' ready for workflow {} — resuming", wait.ref.waitName, wait.ref.workflowId)
                runner.run(wait.ref.workflowId.value)
            }
        }.start(scope)
        log.info("signal poller started (scan interval {})", config.pollInterval)
        config.demoOrderId?.let { startDemoOrder(scope, journal, runner, it) }
    }

    routing {
        get("/health") { call.respondText("ok") }
        get("/orders/{id}") {
            val id = checkNotNull(call.parameters["id"])
            val wfId = WorkflowId(id)
            val wait = journal.lookupSignalWait(SignalWaitRef(wfId, APPROVAL_SIGNAL_NAME))
            val status = when {
                journal.lookup(StepRef(wfId, "notify")) is StepOutcome.Completed -> "COMPLETED(approved)"
                journal.lookup(StepRef(wfId, "notifyRejection")) is StepOutcome.Completed -> "COMPLETED(rejected)"
                wait != null -> "${wait.status}(deadline=${wait.deadline})"
                else -> "UNKNOWN"
            }
            call.respondText("order=$id status=$status")
        }
        post("/orders/{id}") {
            val id = checkNotNull(call.parameters["id"])
            scope.launch { runner.run(id) }
            call.respondText("workflow '$id' started — watch the logs", status = HttpStatusCode.Accepted)
        }
        post("/orders/{id}/approve") { call.respondSignal(journal, approved = true) }
        post("/orders/{id}/reject") { call.respondSignal(journal, approved = false) }
    }
}

private suspend fun ApplicationCall.respondSignal(journal: PostgresJournal, approved: Boolean) {
    val id = checkNotNull(parameters["id"])
    val key = request.headers["Idempotency-Key"]?.takeIf { it.isNotBlank() }
    val result = SuspendoEngine.sendSignal(journal, WorkflowId(id), APPROVAL_SIGNAL_NAME, approved, idempotencyKey = key)
    val (status, body) = when (result) {
        is SendSignalResult.Accepted ->
            HttpStatusCode.Accepted to "Accepted(signalId=${result.signalId}) — workflow '$id' approved=$approved"
        is SendSignalResult.Duplicate ->
            HttpStatusCode.OK to "Duplicate(signalId=${result.signalId}) — already recorded for workflow '$id'"
        is SendSignalResult.WorkflowAlreadyTerminal ->
            HttpStatusCode.Conflict to "WorkflowAlreadyTerminal(workflowId=${result.workflowId}) — workflow '$id' already finished"
    }
    respondText(body, status = status)
}

private fun Application.startAdoptionWorker(
    scope: CoroutineScope,
    config: AppConfig,
    journal: PostgresJournal,
    runner: ApprovalWorkflowRunner,
) = scope.launch {
    log.info("adoption worker {} started (lease {}, poll {})", journal.workerId, config.leaseDuration, config.adoptionInterval)
    while (isActive) {
        val claimed = journal.claimNext(journal.workerId, config.leaseDuration)
        if (claimed == null) { delay(config.adoptionInterval); continue }
        try {
            log.info("adopted workflow {} — step '{}' (attempt {}) re-executes", claimed.workflowId, claimed.stepName, claimed.attempt)
            coroutineScope {
                val heartbeat = launch {
                    while (isActive) {
                        delay(config.leaseDuration / 3)
                        journal.renewWorkflowLease(claimed.workflowId, journal.workerId, config.leaseDuration)
                    }
                }
                try { runner.run(claimed.workflowId.value) } finally { heartbeat.cancel() }
            }
        } catch (cause: CancellationException) {
            throw cause
        } catch (cause: Exception) {
            log.error("replaying adopted workflow {} failed — lease will expire", claimed.workflowId, cause)
            delay(config.adoptionInterval)
        }
    }
}

private fun Application.startDemoOrder(
    scope: CoroutineScope,
    journal: PostgresJournal,
    runner: ApprovalWorkflowRunner,
    demoOrder: String,
) = scope.launch {
    val wait = journal.lookupSignalWait(SignalWaitRef(WorkflowId(demoOrder), APPROVAL_SIGNAL_NAME))
    when {
        wait?.status == SignalWaitStatus.WAITING -> log.info(
            "demo workflow '{}' is still WAITING for signal '{}' (deadline {}) — POST /orders/{}/approve or /reject",
            demoOrder, APPROVAL_SIGNAL_NAME, wait.deadline, demoOrder,
        )
        runner.hasJournalState(demoOrder) ->
            log.info("demo workflow '{}' already has journal state — recovery loops own it", demoOrder)
        else -> {
            log.info("starting demo workflow '{}' — no journal state, first run", demoOrder)
            runner.run(demoOrder)
        }
    }
}
