package no.kartverket.matrikkel.kafkaclient

import assertk.assertFailure
import assertk.assertThat
import assertk.assertions.hasSize
import assertk.assertions.isEmpty
import assertk.assertions.isEqualTo
import assertk.assertions.isInstanceOf
import assertk.assertions.isNull
import io.ktor.client.plugins.ClientRequestException
import io.ktor.client.plugins.ServerResponseException
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.http.Url
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.currentTime
import kotlinx.coroutines.test.runTest
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import okhttp3.mockwebserver.QueueDispatcher
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import kotlin.time.Clock
import kotlin.time.Duration.Companion.seconds

class MessageConsumerTest {
    private val server = MockWebServer().apply {
        dispatcher = QueueDispatcher().apply { setFailFast(true) }
    }
    private val clientConfig = MessageConsumer.Config(
        server = Url(server.url("/").toString()),
        topic = "test-topic",
        keySerializer = StringSerde,
        valueSerializer = StringSerde,
        correlationIdProvider = { "test-correlation-id" },
        consumerGroup = "test-group",
        instanceId = "test-instance-id",
        initialOffsetPolicy = InitialOffsetPolicy.EARLIEST,
    )

    private val publishedAt = Clock.System.now()

    val pollRecord = PollRecord(
        key = "my-key".encodeToByteArray(),
        payload = "my-value".encodeToByteArray(),
        sequence = 1L,
        publishedAt = publishedAt,
    )
    private val pollResponse = PollResponse(
        leaseToken = "test-lease-token",
        records = listOf(
            pollRecord
        ),
    )


    @AfterEach
    fun tearDown() {
        server.shutdown()
    }

    @Test
    fun `check for correct request data with default config`() = runTest {
        server.enqueueCborResponse(pollResponse)
        server.start()

        val consumer = MessageConsumer.Impl(config = clientConfig)

        consumer.poll()
        consumer.close()

        val request = server.takeRequests(1).first()
        assertThat(request.method).isEqualTo("POST")
        assertThat(request.path).isEqualTo("/topics/test-topic/poll")
        assertThat(request.getHeader(HttpHeaders.XCorrelationId)).isEqualTo("test-correlation-id")
        assertThat(request.getHeader(HttpHeaders.Accept)).isEqualTo("application/cbor")
        assertThat(request.getHeader(HttpHeaders.ContentType)).isEqualTo("application/cbor")
        assertThat(request.getHeader(HttpHeaders.UserAgent)).isEqualTo("kafka-light-client/$PROTOCOL_VERSION")
    }

    @Test
    fun `check for correct request body`() = runTest {
        server.enqueueCborResponse(pollResponse)
        server.start()

        val consumer = MessageConsumer.Impl(config = clientConfig)

        consumer.poll()
        consumer.close()

        val request = server.takeRequests(1).first()
        val body = request.responseBody<PollRequest>()
        assertThat(body.consumerGroup).isEqualTo("test-group")
        assertThat(body.instanceId).isEqualTo("test-instance-id")
        assertThat(body.maxRecords).isEqualTo(100)
        assertThat(body.initialOffsetPolicy).isEqualTo(InitialOffsetPolicy.EARLIEST)
    }

    @Test
    fun `should use maxRecords when set`() = runTest {
        server.enqueueCborResponse(pollResponse)
        server.start()

        val consumer = MessageConsumer.Impl(config = clientConfig)

        consumer.poll(maxRecords = 5)
        consumer.close()

        val request = server.takeRequests(1).first()
        val body = request.responseBody<PollRequest>()
        assertThat(body.consumerGroup).isEqualTo("test-group")
        assertThat(body.instanceId).isEqualTo("test-instance-id")
        assertThat(body.maxRecords).isEqualTo(5)
    }

    @Test
    fun `check that consumer record is mapped correctly`() = runTest {
        server.enqueueCborResponse(pollResponse)
        server.start()

        val consumer = MessageConsumer.Impl(config = clientConfig)

        val pollResult = consumer.poll()
        consumer.close()

        assertThat(pollResult.topic).isEqualTo("test-topic")
        assertThat(pollResult.records).hasSize(1)
        val firstRecord = pollResult.records.first()
        assertThat(firstRecord.topic).isEqualTo("test-topic")
        assertThat(firstRecord.key).isEqualTo("my-key")
        assertThat(firstRecord.value).isEqualTo("my-value")
        assertThat(firstRecord.sequence).isEqualTo(1L)
        assertThat(firstRecord.publishedAt).isEqualTo(publishedAt)
    }

    @Test
    fun `null payload maps to null value`() = runTest {
        server.enqueueCborResponse(pollResponse.copy(records = listOf(pollRecord.copy(payload = null))))
        server.start()

        val consumer = MessageConsumer.Impl(config = clientConfig)

        val pollResult = consumer.poll()
        consumer.close()

        assertThat(pollResult.topic).isEqualTo("test-topic")
        assertThat(pollResult.records).hasSize(1)
        val firstRecord = pollResult.records.first()
        assertThat(firstRecord.topic).isEqualTo("test-topic")
        assertThat(firstRecord.key).isEqualTo("my-key")
        assertThat(firstRecord.value).isNull()
    }

    @Test
    fun `empty pollresponse list returns empty consumer records list`() = runTest {
        server.enqueueCborResponse(pollResponse.copy(records = emptyList()))
        server.start()

        val consumer = MessageConsumer.Impl(config = clientConfig)

        val pollResult = consumer.poll()
        consumer.close()

        assertThat(pollResult.topic).isEqualTo("test-topic")
        assertThat(pollResult.records).isEmpty()
    }

    @Test
    fun `should wait for default timeout if locked and return empty list`() = runTest {
        server.enqueueCborResponse(ErrorResponse("locked", "Could not acquire lease"), code = HttpStatusCode.Locked.value)
        server.start()

        val consumer = MessageConsumer.Impl(config = clientConfig)

        val pollResult = consumer.poll()
        consumer.close()

        assertThat(pollResult.topic).isEqualTo("test-topic")
        assertThat(pollResult.records).isEmpty()
        assertThat(currentTime).isEqualTo(clientConfig.timeout.inWholeMilliseconds)
    }

    @Test
    fun `should wait for provided timeout instead of config default when locked`() = runTest {
        server.enqueueCborResponse(ErrorResponse("locked", "Could not acquire lease"), code = HttpStatusCode.Locked.value)
        server.start()

        val consumer = MessageConsumer.Impl(config = clientConfig)

        val newTimeout = 5.seconds
        consumer.poll(timeout = newTimeout)
        consumer.close()

        assertThat(currentTime).isEqualTo(newTimeout.inWholeMilliseconds)
    }

    @Test
    fun `retries on server error`() = runTest {
        repeat(4) {
            server.enqueue(MockResponse().setResponseCode(500))
        }
        server.enqueueCborResponse(pollResponse)
        server.start()

        val consumer = MessageConsumer.Impl(config = clientConfig)

        consumer.poll()
        assertThat(server.requestCount).isEqualTo(5)
        consumer.close()
    }

    @Test
    fun `throws error after maxRetries is reached and still fails`() = runTest {
        repeat(3) {
            server.enqueue(MockResponse().setResponseCode(500))
        }
        server.start()

        val consumer = MessageConsumer.Impl(
            config = clientConfig.copy(
                maxRetries = 2,
            ),
        )

        assertFailure {
            consumer.poll()
        }.isInstanceOf<ServerResponseException>()

        consumer.close()

        assertThat(server.requestCount).isEqualTo(3)
    }

    @Test
    fun `should throw standard ktor-error if deserialization of ErrorResponse fails`() = runTest {
        server.enqueue(MockResponse().setResponseCode(400))
        server.start()

        val consumer = MessageConsumer.Impl(config = clientConfig)

        assertFailure {
            consumer.poll()
        }.isInstanceOf<ClientRequestException>()

        consumer.close()
    }

    @Test
    fun `should throw error on 400-errors other than 423-locked`() = runTest {
        server.enqueueCborResponse(ErrorResponse("TEST-01", "Something was wrong"), code = 403)
        server.start()

        MessageConsumer.Impl(config = clientConfig).use { consumer ->
            assertFailure {
                consumer.poll()
            }.isInstanceOf<KafkaClientException>()
        }
    }

    @Test
    fun `poll keeps track of latest delivered message`(): Unit = runBlocking {
        server.enqueueCborResponse(pollResponse)
        server.enqueueCborResponse(CommitResponse("updated-lease-token"))
        server.start()

        val consumer = MessageConsumer.Impl(config = clientConfig)

        consumer.poll()
        assertThat(consumer.uncommittedSequence).isEqualTo(1)
    }

    @Test
    fun `commit is skipped when poll returned no records`(): Unit = runBlocking {
        server.enqueueCborResponse(pollResponse.copy(records = emptyList()))
        server.start()

        val consumer = MessageConsumer.Impl(config = clientConfig)

        consumer.poll()
        consumer.commitSync()
        consumer.close()

        assertThat(consumer.uncommittedSequence).isNull()
        assertThat(server.requestCount).isEqualTo(2)
    }

    @Test
    fun `empty poll keeps sequence from previous poll for commit`(): Unit = runBlocking {
        server.enqueueCborResponse(pollResponse)
        server.enqueueCborResponse(pollResponse.copy(records = emptyList()))
        server.enqueueCborResponse(CommitResponse("updated-lease-token"))
        server.start()

        val consumer = MessageConsumer.Impl(config = clientConfig)

        consumer.poll()
        consumer.poll()
        consumer.commitSync()
        consumer.close()

        val commitRequest = server.takeRequests(3).last()
        assertThat(commitRequest.path).isEqualTo("/topics/test-topic/commit")
        assertThat(commitRequest.responseBody<CommitRequest>().sequence).isEqualTo(1L)
    }

    @Test
    fun `locked poll keeps sequence from previous poll for commit`() = runTest {
        server.enqueueCborResponse(pollResponse)
        server.enqueueCborResponse(ErrorResponse("locked", "Could not acquire lease"), code = HttpStatusCode.Locked.value)
        server.enqueueCborResponse(CommitResponse("updated-lease-token"))
        server.start()

        val consumer = MessageConsumer.Impl(config = clientConfig)

        consumer.poll()
        consumer.poll()
        consumer.commitSync()
        consumer.close()

        val commitRequest = server.takeRequests(3).last()
        assertThat(commitRequest.path).isEqualTo("/topics/test-topic/commit")
        assertThat(commitRequest.responseBody<CommitRequest>().sequence).isEqualTo(1L)
    }

    @Test
    fun `commit is only sent once per poll`(): Unit = runBlocking {
        server.enqueueCborResponse(pollResponse)
        server.enqueueCborResponse(CommitResponse("updated-lease-token"))
        server.start()

        val consumer = MessageConsumer.Impl(config = clientConfig)

        consumer.poll()
        consumer.commitSync()
        consumer.commitSync()
        consumer.close()

        assertThat(consumer.uncommittedSequence).isNull()
        assertThat(server.requestCount).isEqualTo(3)
    }

    @Test
    fun `commit uses tracked sequence number, and updates lease`(): Unit = runBlocking {
        server.enqueueCborResponse(pollResponse)
        server.enqueueCborResponse(CommitResponse("updated-lease-token"))
        server.start()

        val consumer = MessageConsumer.Impl(config = clientConfig)

        consumer.poll()
        assertThat(consumer.leaseToken).isEqualTo("test-lease-token")
        consumer.commitSync()
        assertThat(consumer.leaseToken).isEqualTo("updated-lease-token")

        val commitRequest = server.takeRequests(2).last()
        val body = commitRequest.responseBody<CommitRequest>()

        assertThat(body.leaseToken).isEqualTo("test-lease-token")
        assertThat(body.sequence).isEqualTo(1)
    }

    @Test
    fun `seek clears uncommitted sequence`(): Unit = runBlocking {
        server.enqueueCborResponse(pollResponse)
        server.enqueueCborResponse(SeekResponse())
        server.start()

        val consumer = MessageConsumer.Impl(config = clientConfig)
        consumer.poll()
        consumer.seek(13L)

        assertThat(consumer.uncommittedSequence).isNull()
        server.takeRequest()
        val seekRequest = server.takeRequest()
        val body = seekRequest.responseBody<SeekRequest>()

        assertThat(body.consumerGroup).isEqualTo("test-group")
        assertThat(body.sequence).isEqualTo(13L)
        assertThat(body.leaseToken).isEqualTo("test-lease-token")
    }

    @Test
    fun `seek uses current lease token and updates it`(): Unit = runBlocking {
        server.enqueueCborResponse(pollResponse)
        server.enqueueCborResponse(SeekResponse("updated-lease-token"))
        server.start()

        val consumer = MessageConsumer.Impl(config = clientConfig)
        consumer.poll()
        consumer.seekOrThrow(0L)

        val body = server.takeRequests(2).last().responseBody<SeekRequest>()
        assertThat(body.leaseToken).isEqualTo("test-lease-token")
        assertThat(consumer.leaseToken).isEqualTo("updated-lease-token")
        assertThat(consumer.uncommittedSequence).isNull()
    }

    @Test
    fun `seek drops lease token when locked so the next seek is done without it`(): Unit = runBlocking {
        server.enqueueCborResponse(pollResponse)
        server.enqueueCborResponse(ErrorResponse("locked", "Could not find lease"), code = HttpStatusCode.Locked.value)
        server.enqueueCborResponse(SeekResponse())
        server.start()

        val consumer = MessageConsumer.Impl(config = clientConfig)
        consumer.poll()
        assertFailure { consumer.seekOrThrow(0L) }.isInstanceOf<MessageConsumer.LockedTopicException>()
        assertThat(consumer.leaseToken).isNull()
        consumer.seekOrThrow(0L)

        val (_, lockedSeek, retriedSeek) = server.takeRequests(3)
        assertThat(lockedSeek.responseBody<SeekRequest>().leaseToken).isEqualTo("test-lease-token")
        assertThat(retriedSeek.responseBody<SeekRequest>().leaseToken).isNull()
    }

    @Test
    fun `close releases the held lease`(): Unit = runBlocking {
        server.enqueueCborResponse(pollResponse)
        server.enqueueCborResponse(ReleaseResponse())
        server.start()

        val consumer = MessageConsumer.Impl(config = clientConfig)
        consumer.poll()
        consumer.close()

        val releaseRequest = server.takeRequests(2).last()
        assertThat(releaseRequest.path).isEqualTo("/topics/test-topic/release")
        assertThat(releaseRequest.responseBody<ReleaseRequest>().leaseToken).isEqualTo("test-lease-token")
        assertThat(consumer.leaseToken).isNull()
    }

    @Test
    fun `close does not fail if release fails`(): Unit = runBlocking {
        server.enqueueCborResponse(pollResponse)
        server.enqueueCborResponse(ErrorResponse("TEST-01", "Something was wrong"), code = 403)
        server.start()

        val consumer = MessageConsumer.Impl(config = clientConfig)
        consumer.poll()
        consumer.close()

        assertThat(server.requestCount).isEqualTo(2)
    }
}