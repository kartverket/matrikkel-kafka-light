package no.kartverket.matrikkel.broker.utils

import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Tag
import io.micrometer.core.instrument.Tags
import io.micrometer.core.instrument.binder.MeterBinder
import no.kartverket.matrikkel.broker.service.cleanup.Cleanup
import kotlin.time.toJavaDuration

class CleanupMetricsBinder : MeterBinder {
    private fun topicTag(topic: String) = Tags.of("topic", topic)
    object Policy {
        val Compact = Tag.of("policy", "compact")
        val Delete = Tag.of("policy", "delete")
    }

    private lateinit var registry: MeterRegistry

    override fun bindTo(registry: MeterRegistry) {
        this.registry = registry
    }

    fun record(result: Cleanup.Result) {
        registry.timer("cleanup_duration", topicTag(result.topic))
            .record(result.duration.toJavaDuration())

        registry.counter("records_deleted", topicTag(result.topic) + Policy.Compact)
            .increment(result.deletedByCompact.toDouble())

        registry.counter("records_deleted", topicTag(result.topic) + Policy.Delete)
            .increment(result.deletedByRetention.toDouble())
    }
}
