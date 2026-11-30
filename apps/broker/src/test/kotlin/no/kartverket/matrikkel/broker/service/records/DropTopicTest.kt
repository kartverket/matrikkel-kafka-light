package no.kartverket.matrikkel.broker.service.records

import assertk.assertFailure
import assertk.assertThat
import assertk.assertions.isEqualTo
import assertk.assertions.messageContains
import kotlinx.coroutines.runBlocking
import kotliquery.queryOf
import kotliquery.sessionOf
import kotliquery.using
import no.kartverket.matrikkel.broker.domain.Topic
import no.kartverket.matrikkel.broker.domain.TopicAccessControlList
import no.kartverket.no.kartverket.matrikkel.broker.service.records.TestUtils.createLease
import no.kartverket.no.kartverket.matrikkel.broker.service.records.TestUtils.createOffset
import no.kartverket.no.kartverket.matrikkel.broker.testutils.RawRecord
import no.kartverket.no.kartverket.matrikkel.broker.testutils.WithDatabase
import no.kartverket.no.kartverket.matrikkel.broker.testutils.insertRawRecords
import no.kartverket.no.kartverket.matrikkel.broker.testutils.storedSequences
import org.junit.jupiter.api.Test
import kotlin.time.Clock

class DropTopicTest : WithDatabase {
    private val dropped = topic("dropped_topic")
    private val kept = topic("kept_topic")

    @Test
    fun `should delete records, offsets and leases for the topic only`(): Unit = runBlocking {
        listOf(dropped, kept).forEach { topic ->
            dataSource().insertRawRecords(topic.name, (1L..3L).map { RawRecord(it, "key-$it", Clock.System.now()) })
            createOffset(topic, "group-a", 2)
            createLease(topic, "group-b")
        }

        val deleted = dropTopic(dropped.name)

        assertThat(deleted).isEqualTo(Triple(3L, 1L, 2L))
        assertThat(dataSource().storedSequences(dropped.name)).isEqualTo(emptyList())
        assertThat(rowCount("consumer_offsets", dropped.name)).isEqualTo(0L)
        assertThat(rowCount("consumer_leases", dropped.name)).isEqualTo(0L)

        assertThat(dataSource().storedSequences(kept.name)).isEqualTo(listOf(1L, 2L, 3L))
        assertThat(rowCount("consumer_offsets", kept.name)).isEqualTo(1L)
        assertThat(rowCount("consumer_leases", kept.name)).isEqualTo(2L)
    }

    @Test
    fun `should return zero counts for unknown topic`() {
        assertThat(dropTopic("unknown_topic")).isEqualTo(Triple(0L, 0L, 0L))
    }

    @Test
    fun `should not be callable by non-owner`() {
        assertFailure {
            using(sessionOf(dataSource())) { session ->
                // Rolled back on failure, so the role does not outlive the test
                session.transaction { tx ->
                    tx.run(queryOf("CREATE ROLE drop_topic_non_owner").asExecute)
                    tx.run(queryOf("SET LOCAL ROLE drop_topic_non_owner").asExecute)
                    tx.run(queryOf("SELECT * FROM drop_topic(?)", dropped.name).asExecute)
                }
            }
        }.messageContains("permission denied for function drop_topic")
    }

    private fun dropTopic(topic: String): Triple<Long, Long, Long>? =
        using(sessionOf(dataSource())) { session ->
            session.run(
                queryOf("SELECT * FROM drop_topic(?)", topic)
                    .map {
                        Triple(
                            it.long("deleted_records"),
                            it.long("deleted_consumer_offsets"),
                            it.long("deleted_consumer_leases"),
                        )
                    }
                    .asSingle
            )
        }

    private fun rowCount(table: String, topic: String): Long? =
        using(sessionOf(dataSource())) { session ->
            session.run(
                queryOf("SELECT count(*) AS c FROM $table WHERE topic = ?", topic)
                    .map { it.long("c") }
                    .asSingle
            )
        }

    private fun topic(name: String) = Topic(
        name = name,
        acl = TopicAccessControlList(
            publishIdentities = setOf(TopicAccessControlList.WILDCARD),
            consumeIdentities = setOf(TopicAccessControlList.WILDCARD),
        )
    )
}
