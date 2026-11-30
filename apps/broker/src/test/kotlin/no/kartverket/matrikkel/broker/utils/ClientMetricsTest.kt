package no.kartverket.matrikkel.broker.utils

import assertk.assertThat
import assertk.assertions.isEqualTo
import io.ktor.client.request.get
import io.ktor.client.request.header
import io.ktor.http.HttpHeaders
import io.ktor.server.response.respondText
import io.ktor.server.routing.get
import io.ktor.server.testing.testApplication
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import no.kartverket.matrikkel.kafkaclient.USER_AGENT
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import kotlin.test.Test

class ClientMetricsTest {
    @Test
    fun `uses client user-agent as is`() {
        assertThat(metricUserAgent(USER_AGENT)).isEqualTo(USER_AGENT)
        assertThat(metricUserAgent("kafka-light-client/12")).isEqualTo("kafka-light-client/12")
    }

    @ParameterizedTest
    @ValueSource(strings = ["", "Ktor client", "curl/8.4.0", "kafka-light-client/", "kafka-light-client/abc", "kafka-light-client/1x", "kafka-light-client/1 (extra)", "other-kafka-light-client/1"])
    fun `falls back to unknown for unrecognized user-agent`(userAgent: String) {
        assertThat(metricUserAgent(userAgent)).isEqualTo(UNKNOWN_USER_AGENT)
    }

    @Test
    fun `falls back to unknown for missing user-agent`() {
        assertThat(metricUserAgent(null)).isEqualTo(UNKNOWN_USER_AGENT)
    }

    @Test
    fun `counts requests per user-agent and ignores internal endpoints`() = testApplication {
        val registry = SimpleMeterRegistry()
        val clientMetrics = ClientMetricsBinder().also { it.bindTo(registry) }
        install(ClientMetrics) { binder = clientMetrics }
        routing {
            get("/topics/my-topic/metadata") { call.respondText("ok") }
            get("/internal/isAlive") { call.respondText("ok") }
        }

        client.get("/topics/my-topic/metadata") { header(HttpHeaders.UserAgent, USER_AGENT) }
        client.get("/topics/my-topic/metadata") { header(HttpHeaders.UserAgent, USER_AGENT) }
        client.get("/topics/my-topic/metadata") { header(HttpHeaders.UserAgent, "curl/8.4.0") }
        client.get("/internal/isAlive") { header(HttpHeaders.UserAgent, "kube-probe/1.30") }

        fun count(userAgent: String) = registry.find("client_requests").tag("user_agent", userAgent).counter()?.count()
        assertThat(count(USER_AGENT)).isEqualTo(2.0)
        assertThat(count(UNKNOWN_USER_AGENT)).isEqualTo(1.0)
        assertThat(registry.find("client_requests").counters().sumOf { it.count() }).isEqualTo(3.0)
    }
}
