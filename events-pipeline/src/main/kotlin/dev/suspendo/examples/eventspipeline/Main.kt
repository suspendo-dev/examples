package dev.suspendo.examples.eventspipeline

import dev.suspendo.core.Suspendo as SuspendoEngine
import dev.suspendo.core.WorkflowId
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

/** Demo configuration parsed from environment variables (`2s`, `30s`…). */
public data class AppConfig(
    public val dbUrl: String,
    public val dbUser: String,
    public val dbPassword: String,
    public val stageDelay: Duration,
    public val leaseDuration: Duration,
    public val adoptionInterval: Duration,
    public val demoDocumentId: String?,
    public val httpPort: Int,
) {
    public companion object {
        public fun fromEnv(env: Map<String, String> = System.getenv()): AppConfig = AppConfig(
            dbUrl = env.getOrElse("SUSPENDO_DB_URL") { "jdbc:postgresql://localhost:5432/suspendo" },
            dbUser = env.getOrElse("SUSPENDO_DB_USER") { "suspendo" },
            dbPassword = env.getOrElse("SUSPENDO_DB_PASSWORD") { "suspendo" },
            stageDelay = Duration.parse(env.getOrElse("SUSPENDO_STAGE_DELAY") { "2s" }),
            leaseDuration = Duration.parse(env.getOrElse("SUSPENDO_LEASE_DURATION") { "30s" }),
            adoptionInterval = Duration.parse(env.getOrElse("SUSPENDO_ADOPTION_INTERVAL") { "1s" }),
            demoDocumentId = env.getOrElse("SUSPENDO_DEMO_DOCUMENT_ID") { "demo-1" }.ifBlank { null },
            httpPort = env.getOrElse("PORT") { "8080" }.toInt(),
        )
    }
}

/** Optional JSON body of `POST /documents` — `{"id": "my-doc"}`; blank body generates an id. */
@kotlinx.serialization.Serializable
public data class StartDocumentRequest(public val id: String? = null)

public fun main() {
    val config = AppConfig.fromEnv()
    LoggerFactory.getLogger("events-pipeline").info("connecting to {} as {}", config.dbUrl, config.dbUser)
    val dataSource = PGSimpleDataSource().apply {
        setURL(config.dbUrl); user = config.dbUser; password = config.dbPassword
    }
    val journal = PostgresJournal(dataSource, WorkerId.random(), config.leaseDuration)
    val runner = DocumentPipelineRunner(journal, config.stageDelay)
    embeddedServer(Netty, port = config.httpPort) {
        eventsPipelineModule(config, journal = journal, runner = runner)
    }.start(wait = true)
}

public fun Application.eventsPipelineModule(
    config: AppConfig,
    journal: PostgresJournal,
    runner: DocumentPipelineRunner,
) {
    val json = Json
    val scope = CoroutineScope(SupervisorJob() + CoroutineName("suspendo-events-pipeline"))

    monitor.subscribe(ApplicationStopping) { log.info("server stopping — Suspendo workers drain first") }
    install(Suspendo) { this.journal = journal; workers = 4; drainTimeout = 10.seconds }
    monitor.subscribe(ApplicationStopping) {
        scope.cancel()
        log.info("adoption worker stopped — workers drained: {}", attributes[SuspendoDrainResultKey])
    }
    monitor.subscribe(ApplicationStopped) { log.info("server stopped") }

    monitor.subscribe(ApplicationStarted) {
        startAdoptionWorker(scope, config, journal, runner)
        config.demoDocumentId?.let { startDemoDocument(scope, journal, runner, it) }
    }

    routing {
        get("/health") { call.respondText("ok") }
        post("/documents") {
            val request = call.receiveStartRequest(json)
            if (request == null) {
                call.respondText("expected an empty body or JSON {\"id\":\"…\"}", status = HttpStatusCode.BadRequest)
                return@post
            }
            val id = request.id?.takeIf { it.isNotBlank() } ?: "doc-" + java.util.UUID.randomUUID().toString().take(8)
            scope.launch { runner.run(id) }
            call.respondText(
                "document '$id' started — poll GET /documents/$id/progress",
                status = HttpStatusCode.Accepted,
            )
        }
        get("/documents/{id}/progress") {
            val id = checkNotNull(call.parameters["id"])
            val event = SuspendoEngine.pollEvent<Int>(journal, WorkflowId(id), PROGRESS_EVENT)
            if (event == null) {
                call.respondText(
                    "no progress published for document '$id' yet — 404 until the first stage completes",
                    status = HttpStatusCode.NotFound,
                )
            } else {
                call.respondText("document=$id progress=${event.payload}/${PIPELINE_STAGES.size} publishedAt=${event.publishedAt}")
            }
        }
        get("/documents/{id}") {
            val id = checkNotNull(call.parameters["id"])
            val event = SuspendoEngine.pollEvent<String>(journal, WorkflowId(id), RESULT_EVENT)
            if (event == null) {
                call.respondText(
                    "no result published for document '$id' yet — the pipeline is not finished (see /progress)",
                    status = HttpStatusCode.NotFound,
                )
            } else {
                call.respondText("document=$id result=${event.payload} publishedAt=${event.publishedAt}")
            }
        }
    }
}

/** Parses the optional `POST /documents` body; `null` (→ HTTP 400) when malformed JSON. */
private suspend fun ApplicationCall.receiveStartRequest(json: Json): StartDocumentRequest? = try {
    val body = receiveText()
    if (body.isBlank()) StartDocumentRequest() else json.decodeFromString<StartDocumentRequest>(body)
} catch (_: SerializationException) {
    null
}

private fun Application.startAdoptionWorker(
    scope: CoroutineScope,
    config: AppConfig,
    journal: PostgresJournal,
    runner: DocumentPipelineRunner,
) = scope.launch {
    log.info("adoption worker {} started (lease {}, poll {})", journal.workerId, config.leaseDuration, config.adoptionInterval)
    while (isActive) {
        val claimed = journal.claimNext(journal.workerId, config.leaseDuration)
        if (claimed == null) { delay(config.adoptionInterval); continue }
        try {
            log.info("adopted workflow {} — stage '{}' (attempt {}) re-executes", claimed.workflowId, claimed.stepName, claimed.attempt)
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

private fun Application.startDemoDocument(
    scope: CoroutineScope,
    journal: PostgresJournal,
    runner: DocumentPipelineRunner,
    demoDocument: String,
) = scope.launch {
    when {
        runner.hasJournalState(demoDocument) ->
            log.info("demo document '{}' already has journal state — recovery loop owns it", demoDocument)
        else -> {
            log.info("starting demo document '{}' — no journal state, first run", demoDocument)
            runner.run(demoDocument)
        }
    }
}
