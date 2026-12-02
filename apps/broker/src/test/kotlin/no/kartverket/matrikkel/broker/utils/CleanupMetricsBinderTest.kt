package no.kartverket.matrikkel.broker.utils

import assertk.assertThat
import assertk.assertions.isEqualTo
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import no.kartverket.matrikkel.broker.service.cleanup.Cleanup
import org.junit.jupiter.api.Test
import java.util.concurrent.TimeUnit
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds

class CleanupMetricsBinderTest {
    private val registry = SimpleMeterRegistry()
    private val binder = CleanupMetricsBinder().also { it.bindTo(registry) }

    private fun count(topic: String, policy: String) =
        registry.get("records_deleted").tags("topic", topic, "policy", policy).counter().count()

    private fun timer(topic: String) = registry.get("cleanup_duration").tags("topic", topic).timer().totalTime(TimeUnit.SECONDS)

    @Test
    fun `records counters per policy`() {
        binder.record(Cleanup.Result("both", 1.seconds, deletedByCompact = 1, deletedByRetention = 2))
        binder.record(Cleanup.Result("both", 1.minutes, deletedByCompact = 0, deletedByRetention = 0))

        assertThat(timer("both")).isEqualTo(61.0)
        assertThat(count("both", "compact")).isEqualTo(1.0)
        assertThat(count("both", "delete")).isEqualTo(2.0)
    }
}
