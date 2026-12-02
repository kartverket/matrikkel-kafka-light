package no.kartverket.matrikkel.broker.service.cleanup

import assertk.assertFailure
import assertk.assertThat
import assertk.assertions.isEqualTo
import assertk.assertions.messageContains
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotliquery.TransactionalSession
import kotliquery.queryOf
import kotliquery.sessionOf
import no.kartverket.matrikkel.broker.domain.CleanupPolicy
import no.kartverket.matrikkel.broker.repository.DbMutex
import no.kartverket.matrikkel.broker.domain.Topic
import no.kartverket.matrikkel.broker.domain.TopicAccessControlList
import no.kartverket.no.kartverket.matrikkel.broker.testutils.RawRecord
import no.kartverket.no.kartverket.matrikkel.broker.testutils.WithDatabase
import no.kartverket.no.kartverket.matrikkel.broker.testutils.insertRawRecords
import no.kartverket.no.kartverket.matrikkel.broker.testutils.storedSequences
import org.junit.jupiter.api.Test
import java.time.OffsetDateTime
import java.time.ZoneOffset
import kotlin.time.Clock
import kotlin.time.Duration
import kotlin.time.Duration.Companion.days
import kotlin.time.Duration.Companion.hours
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.Instant
import kotlin.time.toJavaInstant

class CleanupServiceTest : WithDatabase {
    private val now = Instant.parse("2026-01-20T12:00:00Z")
    private val clock = object : Clock {
        override fun now() = now
    }

    private val service: Cleanup.Service = Cleanup.ServiceImpl(dataSource(), batchSize = 2, clock = clock)

    private fun cleanup(topic: Topic) = runBlocking { service.cleanup(topic) }

    private fun remaining(topic: Topic) = dataSource().storedSequences(topic.name)

    private inner class RecordsBuilder {
        val records = mutableListOf<RawRecord>()

        fun record(
            key: String,
            age: Duration,
            payload: String? = "v",
            producer: String = "producer-a"
        ) {
            records += RawRecord(records.size + 1L, key, now - age, payload, producer)
        }
    }

    private fun topicMock(
        name: String = "cleanup-topic",
        compactionPolicy: CleanupPolicy.Compact? = null,
        deletionPolicy: CleanupPolicy.Delete? = null,
        build: RecordsBuilder.() -> Unit,
    ): Topic {
        val topic = Topic(
            name = name,
            acl = TopicAccessControlList(setOf("*"), setOf("*")),
            compactionPolicy = compactionPolicy,
            deletionPolicy = deletionPolicy,
        )
        dataSource().insertRawRecords(topic.name, RecordsBuilder().apply(build).records)
        return topic
    }

    @Test
    fun `empty policy set deletes nothing`() {
        val topic = topicMock {
            record(key = "A", age = 10.days)
            record(key = "A", age = 9.days)
            record(key = "A", age = 8.days, payload = null)
        }

        val result = cleanup(topic)

        assertThat(result.totalDeleted).isEqualTo(0)
        assertThat(remaining(topic)).isEqualTo(listOf(1L, 2L, 3L))
    }

    @Test
    fun `compact removes older versions but keeps latest per key`() {
        val topic = topicMock(compactionPolicy = CleanupPolicy.Compact()) {
            record(key = "A", age = 10.days)
            record(key = "B", age = 10.days)
            record(key = "A", age = 9.days)
            record(key = "B", age = 9.days)
            record(key = "A", age = 8.days)
        }

        val result = cleanup(topic)

        assertThat(remaining(topic)).isEqualTo(listOf(4L, 5L))
        assertThat(result.deletedByCompact).isEqualTo(3)
        assertThat(result.deletedByRetention).isEqualTo(0)
    }

    @Test
    fun `records younger than minCompactionLag are kept even when superseded`() {
        val topic = topicMock(compactionPolicy = CleanupPolicy.Compact()) {
            record(key = "A", age = 10.days)
            record(key = "A", age = 2.hours)
            record(key = "A", age = 1.hours)
        }

        val result = cleanup(topic)

        assertThat(remaining(topic)).isEqualTo(listOf(2L, 3L))
    }

    @Test
    fun `head is never deleted even when it is an old tombstone`() {
        val topic = topicMock(compactionPolicy = CleanupPolicy.Compact(tombstoneRetention = 1.hours)) {
            record(key = "A", age = 10.days)
            record(key = "A", age = 10.days, payload = null)
        }

        val result = cleanup(topic)

        assertThat(remaining(topic)).isEqualTo(listOf(2L))
    }

    @Test
    fun `head is never deleted by delete policy even when older than retention`() {
        val topic = topicMock(deletionPolicy = CleanupPolicy.Delete(retention = 2.days)) {
            record(key = "A", age = 10.days)
            record(key = "B", age = 10.days)
        }

        cleanup(topic)

        assertThat(remaining(topic)).isEqualTo(listOf(2L))
    }

    @Test
    fun `tombstone is removed only after tombstoneRetention`() {
        val topic = topicMock(compactionPolicy = CleanupPolicy.Compact(tombstoneRetention = 5.days)) {
            record(key = "A", age = 10.days)
            record(key = "A", age = 10.days, payload = null)
            record(key = "B", age = 3.days, payload = null)
            record(key = "C", age = 2.days)
        }

        cleanup(topic)

        // A: value superseded and old tombstone removed. B: tombstone younger than retention is kept.
        assertThat(remaining(topic)).isEqualTo(listOf(3L, 4L))
    }

    @Test
    fun `tombstone before minCompactionLag is kept even when older than tombstoneRetention`() {
        val topic = topicMock(compactionPolicy = CleanupPolicy.Compact(tombstoneRetention = 1.hours)) {
            record(key = "A", age = 10.days)
            record(key = "B", age = 2.hours, payload = null)
            record(key = "C", age = 1.hours)
        }

        cleanup(topic)
        assertThat(remaining(topic)).isEqualTo(listOf(1L, 2L, 3L))
    }

    @Test
    fun `delete policy removes records older than retention`() {
        val topic = topicMock(deletionPolicy = CleanupPolicy.Delete(retention = 3.days)) {
            record(key = "A", age = 10.days)
            record(key = "B", age = 5.days)
            record(key = "C", age = 2.days)
            record(key = "D", age = 12.hours)
            record(key = "E", age = 1.hours)
        }

        val result = cleanup(topic)

        assertThat(remaining(topic)).isEqualTo(listOf(3L, 4L, 5L))
        assertThat(result.deletedByRetention).isEqualTo(2)
        assertThat(result.deletedByCompact).isEqualTo(0)
    }

    @Test
    fun `compact and delete combined count deletions per policy`() {
        val topic = topicMock(
            deletionPolicy = CleanupPolicy.Delete(retention = 7.days),
            compactionPolicy =  CleanupPolicy.Compact()) {
            record(key = "A", age = 6.days)
            record(key = "B", age = 8.days)
            record(key = "A", age = 5.days)
            record(key = "C", age = 2.days)
            record(key = "D", age = 1.hours)
        }

        val result = cleanup(topic)

        assertThat(remaining(topic)).isEqualTo(listOf(3L, 4L, 5L))
        assertThat(result.deletedByCompact).isEqualTo(1)
        assertThat(result.deletedByRetention).isEqualTo(1)
        assertThat(result.totalDeleted).isEqualTo(2)
    }

    @Test
    fun `deletes more records than fit in one batch`() {
        val topic = topicMock(compactionPolicy = CleanupPolicy.Compact()) {
            repeat(5) { record(key = "A", age = 10.days) }
            record(key = "A", age = 1.hours)
        }

        val result = cleanup(topic)

        assertThat(remaining(topic)).isEqualTo(listOf(6L))
        assertThat(result.deletedByCompact).isEqualTo(5)
    }

    @Test
    fun `same key from different producers is compacted`() {
        val topic = topicMock(compactionPolicy = CleanupPolicy.Compact()) {
            record(key = "A", age = 10.days, producer = "producer-a")
            record(key = "A", age = 9.days, producer = "producer-b")
            record(key = "A", age = 8.days, producer = "producer-c")
        }

        cleanup(topic)

        assertThat(remaining(topic)).isEqualTo(listOf(3L))
    }

    @Test
    fun `skips without waiting when another transaction holds the cleanup lock`() {
        val topic = topicMock(compactionPolicy = CleanupPolicy.Compact()) {
            record(key = "A", age = 10.days)
            record(key = "A", age = 9.days)
        }

        val result = inTransaction { tx ->
            context(tx) { DbMutex.lock(Cleanup.CleanupLock, topic.name) }
            runBlocking { withTimeout(10.seconds) { service.cleanup(topic) } }
        }

        assertThat(result.totalDeleted).isEqualTo(0)
        assertThat(remaining(topic)).isEqualTo(listOf(1L, 2L))
    }

    @Test
    fun `cleanup runs again once the lock is released`() {
        val topic = topicMock(compactionPolicy = CleanupPolicy.Compact()) {
            record(key = "A", age = 10.days)
            record(key = "A", age = 9.days)
        }
        inTransaction { tx ->
            context(tx) { DbMutex.lock(Cleanup.CleanupLock, topic.name) }
            runBlocking { service.cleanup(topic) }
        }

        val result = cleanup(topic)

        assertThat(result.deletedByCompact).isEqualTo(1)
        assertThat(remaining(topic)).isEqualTo(listOf(2L))
    }

    @Test
    fun `batch fails instead of hanging when it exceeds batchTimeout`() {
        val topic = topicMock(compactionPolicy = CleanupPolicy.Compact()) {
            record(key = "A", age = 10.days)
            record(key = "A", age = 9.days)
        }
        val impatient = Cleanup.ServiceImpl(dataSource(), batchSize = 2, clock = clock, batchTimeout = 200.milliseconds)

        inTransaction { tx ->
            // Holds the row lock on the row compaction wants to delete, so the DELETE blocks.
            tx.run(queryOf("select 1 from records where topic = ? and sequence = 1 for update", topic.name).asExecute)
            assertFailure {
                runBlocking { withTimeout(10.seconds) { impatient.cleanup(topic) } }
            }.messageContains("statement timeout")
        }

        assertThat(remaining(topic)).isEqualTo(listOf(1L, 2L))
    }

    @Test
    fun `compaction of a large topic finishes within batchTimeout`() {
        // Without an index on (topic, record_key, sequence), compaction is quadratic in the number of rows in the
        // topic and a batch on a large topic runs for hours. 50 000 unique keys plus 10 superseded ones.
        val topic = Topic(
            name = "large-topic",
            acl = TopicAccessControlList(setOf("*"), setOf("*")),
            compactionPolicy = CleanupPolicy.Compact(),
        )
        val uniqueKeys = 50_000
        insertUniqueKeys(topic.name, count = uniqueKeys, publishedAt = now - 10.days)
        dataSource().insertRawRecords(
            topic.name,
            (1..10).map { i -> RawRecord(uniqueKeys + i.toLong(), "key-$i", now - 9.days) }
        )
        val strict = Cleanup.ServiceImpl(dataSource(), clock = clock, batchTimeout = 5.seconds)

        val result = runBlocking { withTimeout(30.seconds) { strict.cleanup(topic) } }

        assertThat(result.deletedByCompact).isEqualTo(10)
    }

    private fun insertUniqueKeys(topic: String, count: Int, publishedAt: Instant) {
        sessionOf(dataSource()).use { session ->
            session.run(
                queryOf(
                    """
                    INSERT INTO records (topic, sequence, producer_identity, record_key, idempotency_key, correlation_id, payload, published_at)
                    SELECT :topic, s, 'producer-a', convert_to('key-' || s, 'UTF8'), 'idem-' || s, gen_random_uuid(),
                           convert_to('v', 'UTF8'), :publishedAt
                    FROM generate_series(1, :count) s
                    """.trimIndent(),
                    mapOf(
                        "topic" to topic,
                        "count" to count,
                        "publishedAt" to OffsetDateTime.ofInstant(publishedAt.toJavaInstant(), ZoneOffset.UTC),
                    )
                ).asUpdate
            )
        }
    }

    private fun <T> inTransaction(block: (TransactionalSession) -> T): T =
        sessionOf(dataSource()).use { session -> session.transaction(block) }

    @Test
    fun `other topics are untouched`() {
        val topic = topicMock(
            deletionPolicy = CleanupPolicy.Delete(retention = 2.days),
            compactionPolicy =  CleanupPolicy.Compact()) {
            record(key = "A", age = 10.days)
            record(key = "A", age = 9.days)
        }
        val other = topicMock(compactionPolicy = CleanupPolicy.Compact(), name = "other-topic") {
            record(key = "A", age = 10.days)
            record(key = "A", age = 9.days)
        }

        cleanup(topic)

        assertThat(remaining(topic)).isEqualTo(listOf(2L))
        assertThat(remaining(other)).isEqualTo(listOf(1L, 2L))
    }
}
