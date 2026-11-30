package no.kartverket.matrikkel.broker.api

import io.ktor.http.HttpHeaders
import io.ktor.server.application.*
import io.ktor.server.auth.*
import io.ktor.server.auth.jwt.*
import io.ktor.server.request.receive
import io.ktor.server.response.*
import io.ktor.server.routing.*
import no.kartverket.matrikkel.broker.ServiceException
import no.kartverket.matrikkel.broker.domain.ServiceIdentity
import no.kartverket.matrikkel.broker.domain.Topic
import no.kartverket.matrikkel.broker.domain.TopicCatalog
import no.kartverket.matrikkel.broker.service.records.Records
import no.kartverket.matrikkel.kafkaclient.MetadataResponse
import no.kartverket.matrikkel.kafkaclient.PollRequest
import no.kartverket.matrikkel.kafkaclient.PublishRequest
import kotlin.uuid.Uuid

fun Route.topicRoutes(
    topicCatalog: TopicCatalog,
    recordsService: Records.Service,
) {
    with(topicCatalog) {
        route("/topics/{topic}") {
            get("metadata") {
                val topic = call.topicParam()
                val identity = call.serviceIdentity()
                call.respond(
                    MetadataResponse(
                        topic = topic.name,
                        identity = identity.value,
                        canPublish = topic.acl.canPublish(identity),
                        canConsume = topic.acl.canConsume(identity),
                    )
                )
            }

            post("publish") {
                val topic = call.topicParam()
                val identity = call.serviceIdentity()
                val request = call.receive<PublishRequest>()
                val correlationId = Uuid.parseOrNull(call.request.headers[HttpHeaders.XCorrelationId] ?: "")

                call.respondResult(
                    when {
                        !topic.acl.canPublish(identity) -> forbidden()
                        correlationId == null -> badRequest("invalid_request", "Missing or invalid ${HttpHeaders.XCorrelationId} header")
                        request.idempotencyKey.isBlank() -> badRequest("invalid_request", "idempotencyKey cannot be blank")
                        request.records.size !in 1.. 1000 -> badRequest("invalid_request", "number of records must be in range 1..1000")
                        !topic.tombstonesAllowed && request.records.any { it.payload == null } -> badRequest("tombstones_not_allowed", "Payload cannot be null")
                        request.records.any { it.key.isEmpty() } -> badRequest("invalid_request", "recordKey cannot be blank")
                        else -> {
                            recordsService.publish(
                                ctx = Records.Service.Ctx(
                                    topic = topic,
                                    identity = identity,
                                    correlationId = correlationId,
                                ),
                                request = request,
                            )
                        }
                    }
                )
            }

            post("poll") {
                val topic = call.topicParam()
                val identity = call.serviceIdentity()
                val request = call.receive<PollRequest>()
                val correlationId = Uuid.parseOrNull(call.request.headers[HttpHeaders.XCorrelationId] ?: "")

                call.respondResult(
                    when {
                        !topic.acl.canConsume(identity) -> forbidden()
                        correlationId == null -> badRequest("invalid_request", "Missing or invalid ${HttpHeaders.XCorrelationId} header")
                        request.consumerGroup.isBlank() -> badRequest("invalid_request", "Group cannot be null or empty")
                        request.instanceId.isBlank() -> badRequest("invalid_request", "Instance cannot be null or empty")
                        request.maxRecords  !in 1..1000 -> badRequest("invalid_request", "max records must be in range 1..1000")

                        else -> {
                            recordsService.poll(
                                ctx = Records.Service.Ctx(
                                    topic = topic,
                                    identity = identity,
                                    correlationId = correlationId
                                ),
                                request = request,
                            )
                        }
                    }
                )
            }

            post("commit") {
                val topic = call.topicParam()
                val identity = call.serviceIdentity()
                val correlationId = Uuid.parseOrNull(call.request.headers[HttpHeaders.XCorrelationId] ?: "")

                call.respondResult(
                    when {
                        !topic.acl.canConsume(identity) -> forbidden()
                        correlationId == null -> badRequest("invalid_request", "Missing or invalid ${HttpHeaders.XCorrelationId} header")
                        else -> recordsService.commit(
                            ctx = Records.Service.Ctx(
                                topic = topic,
                                identity = identity,
                                correlationId = correlationId
                            ),
                            request = call.receive(),
                        )
                    }
                )
            }

            post("seek") {
                val topic = call.topicParam()
                val identity = call.serviceIdentity()
                val correlationId = Uuid.parseOrNull(call.request.headers[HttpHeaders.XCorrelationId] ?: "")

                call.respondResult(
                    when {
                        !topic.acl.canConsume(identity) -> forbidden()
                        correlationId == null -> badRequest("invalid_request", "Missing or invalid ${HttpHeaders.XCorrelationId} header")
                        else -> recordsService.seek(
                            ctx = Records.Service.Ctx(
                                topic = topic,
                                identity = identity,
                                correlationId = correlationId
                            ),
                            request = call.receive(),
                        )
                    }
                )
            }

            post("heartbeat") {
                val topic = call.topicParam()
                val identity = call.serviceIdentity()
                val correlationId = Uuid.parseOrNull(call.request.headers[HttpHeaders.XCorrelationId] ?: "")

                call.respondResult(
                    when {
                        !topic.acl.canConsume(identity) -> forbidden()
                        correlationId == null -> badRequest("invalid_request", "Missing or invalid ${HttpHeaders.XCorrelationId} header")
                        else -> recordsService.heartbeat(
                            ctx = Records.Service.Ctx(
                                topic = topic,
                                identity = identity,
                                correlationId = correlationId,
                            ),
                            request = call.receive(),
                        )
                    }
                )
            }

            post("release") {
                val topic = call.topicParam()
                val identity = call.serviceIdentity()
                val correlationId = Uuid.parseOrNull(call.request.headers[HttpHeaders.XCorrelationId] ?: "")

                call.respondResult(
                    when {
                        !topic.acl.canConsume(identity) -> forbidden()
                        correlationId == null -> badRequest("invalid_request", "Missing or invalid ${HttpHeaders.XCorrelationId} header")
                        else -> recordsService.release(
                            ctx = Records.Service.Ctx(
                                topic = topic,
                                identity = identity,
                                correlationId = correlationId,
                            ),
                            request = call.receive(),
                        )
                    }
                )
            }
        }
    }
}
private suspend inline fun <reified T : Any> ApplicationCall.respondResult(result: Result<T>) {
    result
        .onSuccess { respond(it) }
        .onFailure { throw it }
}

context(topicCatalog: TopicCatalog)
private fun ApplicationCall.topicParam(): Topic {
    val topicName = parameters["topic"]
    if (topicName.isNullOrBlank()) {
        throw ServiceException.badRequest("missing_topic", "Missing topic path parameter")
    }
    val topic = topicCatalog.getOrNull(topicName)
        ?: throw ServiceException.badRequest("missing_topic", "Topic configuration not found")

    return topic
}

private fun ApplicationCall.serviceIdentity(): ServiceIdentity {
    val subject = principal<JWTPrincipal>()?.subject
    if (subject.isNullOrBlank()) {
        throw ServiceException.unauthorized("unauthorized", "Missing service identity")
    }
    return ServiceIdentity(subject)
}

private fun forbidden(
    code: String = "forbidden",
    message: String = "Service identity not authorized to execute command on this topic"
) = Result.failure<Nothing>(ServiceException.forbidden(code = code, message = message))

private fun badRequest(
    code: String,
    message: String
) = Result.failure<Nothing>(ServiceException.badRequest(code = code, message = message))