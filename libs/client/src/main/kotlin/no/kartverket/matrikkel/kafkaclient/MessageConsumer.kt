package no.kartverket.matrikkel.kafkaclient

import io.ktor.client.*
import io.ktor.client.call.*
import io.ktor.client.request.*
import io.ktor.client.statement.*
import io.ktor.http.*
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import java.io.Closeable
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds
import kotlin.time.Instant

/**
 * These do not go over the wire since they carry type-information.
 * Thus, the client needs to map the over-the-wire representation into ConsumerRecords
 */
data class ConsumerRecords<TKey, TValue>(
    val topic: String,
    val records: List<ConsumerRecord<TKey, TValue>>,
)

data class ConsumerRecord<TKey, TValue>(
    val topic: String,
    val sequence: Long,
    val key: TKey,
    val value: TValue? = null,
    val publishedAt: Instant,
)

interface MessageConsumer<TKey, TValue> : Closeable {
    suspend fun poll(maxRecords: Int? = null, timeout: Duration? = null): ConsumerRecords<TKey, TValue>
    suspend fun pollOrThrow(maxRecords: Int? = null, timeout: Duration? = null): ConsumerRecords<TKey, TValue>
    suspend fun commitSync()
    suspend fun commitSyncOrThrow()
    suspend fun seek(sequence: Long)
    suspend fun seekOrThrow(sequence: Long)
    suspend fun heartbeat()
    suspend fun heartbeatOrThrow()
    suspend fun release()
    suspend fun releaseOrThrow()
    suspend fun metadata(): MetadataResponse

    class LockedTopicException(message: String) : RuntimeException(message)

    data class Config<TKey, TValue>(
        val server: Url,
        val authentication: ClientAuthentication? = null,
        val topic: String,
        val keySerializer: Serde<TKey>,
        val valueSerializer: Serde<TValue>,
        val correlationIdProvider: () -> String,
        val maxRetries: Int = 5,
        val consumerGroup: String,
        val instanceId: String,
        val timeout: Duration = 10.seconds,
        val maxRecords: Int = 100,
        val initialOffsetPolicy: InitialOffsetPolicy
    )

    class Impl<TKey, TValue>(
        private val config: Config<TKey, TValue>,
        private val client: HttpClient = createHttpClient(
            maxRetries = config.maxRetries,
            authentication = config.authentication,
        ),
    ) : MessageConsumer<TKey, TValue> {
        internal var leaseToken: String? = null
        // Sequence of the last delivered record that has not yet been committed.
        // Starts as null so a new consumer never commits a sequence it has not received.
        internal var uncommittedSequence: Long? = null

        override suspend fun poll(
            maxRecords: Int?,
            timeout: Duration?,
        ): ConsumerRecords<TKey, TValue> {
            return try {
                pollOrThrow(maxRecords, timeout)
            } catch (_: LockedTopicException) {
                delay(timeout ?: config.timeout)
                return ConsumerRecords(topic = config.topic, records = emptyList())
            }
        }

        @Throws(LockedTopicException::class)
        override suspend fun pollOrThrow(
            maxRecords: Int?,
            timeout: Duration?,
        ): ConsumerRecords<TKey, TValue> {
            val response = try {
                client.postCBOR(
                    operation = "poll",
                    body = PollRequest(
                        maxRecords = maxRecords ?: config.maxRecords,
                        consumerGroup = config.consumerGroup,
                        instanceId = config.instanceId,
                        initialOffsetPolicy = config.initialOffsetPolicy,
                    )
                )
            } catch (e: KafkaClientException) {
                when (e.status) {
                    HttpStatusCode.Locked -> {
                        throw LockedTopicException("Could not poll. Topic is locked by another consumer")
                    }

                    else -> throw e
                }
            }

            val responseBody = response.body<PollResponse>()
            val records = responseBody.records.map {
                ConsumerRecord(
                    topic = config.topic,
                    sequence = it.sequence,
                    key = config.keySerializer.deserialize(it.key),
                    value = it.payload?.let(config.valueSerializer::deserialize),
                    publishedAt = it.publishedAt,
                )
            }

            this.leaseToken = responseBody.leaseToken
            this.uncommittedSequence = records.lastOrNull()?.sequence ?: this.uncommittedSequence
            
            if (records.isEmpty()) {
                delay(timeout ?: config.timeout)
            }

            return ConsumerRecords(topic = config.topic, records = records)
        }

        override suspend fun commitSync() {
            return try {
                commitSyncOrThrow()
            } catch (_: LockedTopicException) {
                return
            }
        }

        @Throws(LockedTopicException::class)
        override suspend fun commitSyncOrThrow() {
            val sequence = this.uncommittedSequence ?: return
            val token = this.leaseToken ?: return

            val response = try {
                client.postCBOR(
                    operation = "commit",
                    body = CommitRequest(
                        leaseToken = token,
                        sequence = sequence
                    )
                )
            } catch (e: KafkaClientException) {
                when (e.status) {
                    HttpStatusCode.Locked -> throw LockedTopicException("Could not commit. Topic is locked by another consumer")
                    else -> throw e
                }
            }

            val responseBody = response.body<CommitResponse>()
            this.leaseToken = responseBody.leaseToken
            this.uncommittedSequence = null
        }

        override suspend fun seek(sequence: Long) {
            try {
                seekOrThrow(sequence)
            } catch (_: LockedTopicException) {
                return
            }
        }

        @Throws(LockedTopicException::class)
        override suspend fun seekOrThrow(sequence: Long) {
            val token = this.leaseToken
            val response = try {
                client.postCBOR(
                    operation = "seek",
                    body = SeekRequest(
                        consumerGroup = config.consumerGroup,
                        sequence = sequence,
                        leaseToken = token,
                    )
                )
            } catch (e: KafkaClientException) {
                when (e.status) {
                    HttpStatusCode.Locked -> {
                        // The lease is lost, drop it so the next seek is done without a lease
                        if (token != null) this.leaseToken = null
                        throw LockedTopicException("Could not seek. Topic is locked by another consumer")
                    }
                    else -> throw e
                }
            }

            this.leaseToken = response.body<SeekResponse>().leaseToken ?: this.leaseToken
            this.uncommittedSequence = null
        }

        override suspend fun heartbeat() {
            try {
                heartbeatOrThrow()
            } catch (_: LockedTopicException) {
                return
            }
        }

        @Throws(LockedTopicException::class)
        override suspend fun heartbeatOrThrow() {
            val token = this.leaseToken ?: return

            val response = try {
                client.postCBOR(
                    operation = "heartbeat",
                    body = HeartbeatRequest(leaseToken = token)
                )
            } catch (e: KafkaClientException) {
                when (e.status) {
                    HttpStatusCode.Locked -> throw LockedTopicException("Could not complete heartbeat. Topic is locked by another consumer")
                    else -> throw e
                }
            }
            val heartbeat = response.body<HeartbeatResponse>()

            this.leaseToken = heartbeat.leaseToken
        }

        override suspend fun release() {
            try {
                releaseOrThrow()
            } catch (_: LockedTopicException) {
                return
            }
        }

        @Throws(LockedTopicException::class)
        override suspend fun releaseOrThrow() {
            val token = this.leaseToken ?: return

            try {
                client.postCBOR(
                    operation = "release",
                    body = ReleaseRequest(leaseToken = token)
                )
            } catch (e: KafkaClientException) {
                when (e.status) {
                    HttpStatusCode.Locked -> {
                        this.leaseToken = null
                        throw LockedTopicException("Could not release. Lease is no longer held by this consumer")
                    }
                    else -> throw e
                }
            }

            this.leaseToken = null
        }

        override suspend fun metadata(): MetadataResponse {
            return client.get {
                url.takeFrom(config.server).appendPathSegments("topics", config.topic, "metadata")
                header(HttpHeaders.XCorrelationId, config.correlationIdProvider())
                header(HttpHeaders.UserAgent, USER_AGENT)
                accept(ContentType.Application.Cbor)
                contentType(ContentType.Application.Cbor)
            }.body()
        }

        override fun close() {
            try {
                if (leaseToken != null) {
                    runBlocking {
                        withTimeout(config.timeout) { release() }
                    }
                }
            } catch (_: Exception) {
            } finally {
                client.close()
            }
        }

        private suspend inline fun <reified T> HttpClient.postCBOR(
            operation: String,
            body: T,
        ): HttpResponse {
            return this.post {
                url.takeFrom(config.server)
                    .appendPathSegments("topics", config.topic, operation)
                header(HttpHeaders.XCorrelationId, config.correlationIdProvider())
                header(HttpHeaders.UserAgent, USER_AGENT)
                accept(ContentType.Application.Cbor)
                contentType(ContentType.Application.Cbor)
                setBody(body)
            }
        }
    }
}
