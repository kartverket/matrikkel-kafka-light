package no.kartverket.matrikkel.broker.utils

import io.ktor.http.HttpHeaders
import io.ktor.server.application.ApplicationCall
import io.ktor.server.application.createApplicationPlugin
import io.ktor.server.request.header
import io.ktor.server.request.path
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.binder.MeterBinder
import no.kartverket.matrikkel.kafkaclient.CLIENT_NAME

const val UNKNOWN_USER_AGENT = "unknown"
private val clientUserAgentPattern = Regex("""^${Regex.escape(CLIENT_NAME)}/\d{1,6}$""")

fun ApplicationCall.userAgent(): String {
    return request.header(HttpHeaders.UserAgent) ?: UNKNOWN_USER_AGENT
}

/** Only our own client format is used as a metric label, to keep cardinality bounded. */
fun metricUserAgent(userAgent: String?): String {
    return userAgent
        ?.takeIf { clientUserAgentPattern.matches(it) }
        ?: UNKNOWN_USER_AGENT
}


/** Counts requests per client user-agent, so outdated clients can be identified. */
class ClientMetricsBinder : MeterBinder {
    @Volatile
    private var registry: MeterRegistry? = null

    override fun bindTo(registry: MeterRegistry) {
        this.registry = registry
    }

    fun record(userAgent: String?) {
        registry?.counter("client_requests", "user_agent", metricUserAgent(userAgent))?.increment()
    }
}

class ClientMetricsConfig {
    lateinit var binder: ClientMetricsBinder
}

val ClientMetrics = createApplicationPlugin("ClientMetrics", ::ClientMetricsConfig) {
    val binder = pluginConfig.binder
    onCall { call ->
        if (call.request.path().contains("/internal/")) return@onCall
        binder.record(call.request.header(HttpHeaders.UserAgent))
    }
}
