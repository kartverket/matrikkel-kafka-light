package no.kartverket.matrikkel.kafkaclient

import kotlinx.serialization.Serializable
import kotlin.time.Instant

/**
 * Represents a request/responses going over-the-wire between the clients and the broker
 *
 * **NB!!** Might be useful to extract into separate package if we dont want the broker to
 * have a dependency to the client
 */

/**
 * Version of the client-broker wire protocol, independent of the artifact version.
 * Bump this when the wire contract changes. Sent as `User-Agent` and only used for observability.
 */
const val PROTOCOL_VERSION = 1
const val CLIENT_NAME = "kafka-light-client"
const val USER_AGENT = "$CLIENT_NAME/$PROTOCOL_VERSION"

@Serializable
data class ErrorResponse(
    val code: String,
    val message: String,
)

@Serializable
data class PublishRequest(
    val idempotencyKey: String,
    val records: List<PublishRecord>,
)

@Serializable
data class PublishRecord(
    val key: ByteArray,
    val payload: ByteArray?,
)

@Serializable
data class PublishResponse(
    val topic: String,
    val sequence: Long,
    val idempotencyKey: String,
    val publishedAt: Instant,
)

@Serializable
enum class InitialOffsetPolicy {
    EARLIEST, LATEST
}

@Serializable
data class PollRequest (
    val maxRecords: Int,
    val consumerGroup: String,
    val instanceId: String,
    val initialOffsetPolicy: InitialOffsetPolicy,
)

@Serializable
data class PollRecord(
    val key: ByteArray,
    val payload: ByteArray?,
    val sequence: Long,
    val publishedAt: Instant,
)

@Serializable
data class PollResponse (
    val records: List<PollRecord>,
    val leaseToken: String,
)

@Serializable
data class CommitRequest(
    val leaseToken: String,
    val sequence: Long,
)

@Serializable
data class CommitResponse(
    val leaseToken: String,
)

@Serializable
data class SeekRequest(
    val consumerGroup: String,
    val sequence: Long,
    val leaseToken: String? = null,
)

@Serializable
data class SeekResponse(
    val leaseToken: String? = null,
)

@Serializable
data class HeartbeatRequest(
    val leaseToken: String,
)

@Serializable
data class HeartbeatResponse(
    val leaseToken: String
)

@Serializable
data class ReleaseRequest(
    val leaseToken: String,
)

@Serializable
class ReleaseResponse

@Serializable
data class MetadataResponse(
    val topic: String,
    val identity: String,
    val canPublish: Boolean,
    val canConsume: Boolean,
)