package dev.suspendo.examples.updateroundtrip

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
import io.ktor.server.request.receiveText
import io.ktor.server.response.respondText
import io.ktor.server.routing.get
import io.ktor.server.routing.post
import io.ktor.server.routing.routing
import kotlinx.coroutines.*
import kotlinx.serialization.SerializationException
import kotlinx.serialization.json.Json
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
    public val fraudDeadline: Duration,
    public val replyTimeout: Duration,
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
            fraudDeadline = Duration.parse(env.getOrElse("SUSPENDO_FRAUD_DEADLINE") { "24h" }),
            replyTimeout = Duration.parse(env.getOrElse("SUSPENDO_REPLY_TIMEOUT") { "15s" }),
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
    LoggerFactory.getLogger("update-roundtrip").info("connecting to {} as {}", config.dbUrl, config.dbUser)
    val dataSource = PGSimpleDataSource().apply {
        setURL(config.dbUrl); user = config.dbUser; password = config.dbPassword
    }
    val journal = PostgresJournal(dataSource, WorkerId.random(), config.leaseDuration)
    val runner = FraudWorkflowRunner(journal, config.fraudDeadline, config.stepDelay)
    embeddedServer(Netty, port = config.httpPort) {
        updateRoundTripModule(config, journal = journal, runner = runner)
    }.start(wait = true)
}

public fun Application.updateRoundTripModule(
    config: AppConfig,
    journal: PostgresJournal,
    runner: FraudWorkflowRunner,
) {
    val json = Json
    val scope = CoroutineScope(SupervisorJob() + CoroutineName("suspendo-update-roundtrip"))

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
            val wait = journal.lookupSignalWait(SignalWaitRef(wfId, FRAUD_WAIT_NAME))
            val status = when {
                journal.lookup(StepRef(wfId, "ship")) is StepOutcome.Completed -> "COMPLETED(shipped)"
                journal.lookup(StepRef(wfId, "reject")) is StepOutcome.Completed -> "COMPLETED(rejected)"
                wait != null -> "${wait.status}(deadline=${wait.deadline})"
                else -> "UNKNOWN"
            }
            call.respondText("order=$id status=$status")
        }
        post("/orders/{id}") {
            val id = checkNotNull(call.parameters["id"])
            scope.launch { runner.run(id) }
            call.respondText(
                "workflow '$id' started — POST /orders/$id/fraud-answer to answer the fraud check",
                status = HttpStatusCode.Accepted,
            )
        }
        post("/orders/{id}/fraud-answer") {
            val id = checkNotNull(call.parameters["id"])
            val answer = call.receiveFraudAnswer(json) ?: return@post call.respondText(
                "expected JSON body {\"approved\":true,\"reviewer\":\"…\",\"reason\":\"…\"}",
                status = HttpStatusCode.BadRequest,
            )
            call.respondUpdate(journal, config, id, answer)
        }
    }
}

/** Parses the fraud answer from a JSON body; `null` (→ HTTP 400) when absent or malformed. */
private suspend fun ApplicationCall.receiveFraudAnswer(json: Json): FraudAnswer? = try {
    val body = receiveText()
    if (body.isBlank()) null else json.decodeFromString<FraudAnswer>(body)
} catch (_: SerializationException) {
    null
}

/**
 * The `Suspendo.sendUpdate` role: records the answer under the optional `Idempotency-Key`
 * header, surfaces [SendUpdateResult] as 202/200/409, and — for the outcomes that carry an
 * [UpdateHandle] — polls `handle.reply` so the same HTTP response shows the journaled decision.
 */
private suspend fun ApplicationCall.respondUpdate(
    journal: PostgresJournal,
    config: AppConfig,
    id: String,
    answer: FraudAnswer,
) {
    val key = request.headers["Idempotency-Key"]?.takeIf { it.isNotBlank() }
    val result = SuspendoEngine.sendUpdate(journal, WorkflowId(id), FRAUD_WAIT_NAME, answer, idempotencyKey = key)
    when (result) {
        is SendUpdateResult.Accepted -> respondText(
            "Accepted(updateId=${result.updateId}) — workflow '$id' answered; " + describeReply(result.handle, config),
            status = HttpStatusCode.Accepted,
        )
        is SendUpdateResult.Duplicate -> respondText(
            "Duplicate(updateId=${result.updateId}) — same answer already recorded for workflow '$id'; " +
                describeReply(result.handle, config),
            status = HttpStatusCode.OK,
        )
        is SendUpdateResult.WorkflowAlreadyTerminal ->
            respondText(
                "WorkflowAlreadyTerminal(workflowId=${result.workflowId}) — workflow '$id' already finished",
                status = HttpStatusCode.Conflict,
            )
    }
}

/**
 * Polls the durable reply the workflow journals at wait '$FRAUD_WAIT_NAME' — the D19
 * caller side: an HTTP handler polls, never yields. `Accepted` and `Duplicate` callers
 * read the same reply.
 */
private suspend fun ApplicationCall.describeReply(handle: UpdateHandle, config: AppConfig): String {
    val decision = handle.reply<FraudDecision>(config.replyTimeout.toJavaDuration())
    return if (decision != null) {
        "reply received: FraudDecision(outcome=${decision.outcome}, approved=${decision.approved}, ${decision.message})"
    } else {
        "no reply within ${config.replyTimeout} (workflow may still be awaiting or processing)"
    }
}

private fun Application.startAdoptionWorker(
    scope: CoroutineScope,
    config: AppConfig,
    journal: PostgresJournal,
    runner: FraudWorkflowRunner,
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
    runner: FraudWorkflowRunner,
    demoOrder: String,
) = scope.launch {
    val wait = journal.lookupSignalWait(SignalWaitRef(WorkflowId(demoOrder), FRAUD_WAIT_NAME))
    when {
        wait?.status == SignalWaitStatus.WAITING -> log.info(
            "demo workflow '{}' is still WAITING for update '{}' (deadline {}) — POST /orders/{}/fraud-answer",
            demoOrder, FRAUD_WAIT_NAME, wait.deadline, demoOrder,
        )
        runner.hasJournalState(demoOrder) ->
            log.info("demo workflow '{}' already has journal state — recovery loops own it", demoOrder)
        else -> {
            log.info("starting demo workflow '{}' — no journal state, first run", demoOrder)
            runner.run(demoOrder)
        }
    }
}
