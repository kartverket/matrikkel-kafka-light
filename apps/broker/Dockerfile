FROM dhi.io/eclipse-temurin:25.0.5.8.1.2-alpine3.24@sha256:e2566acd4d0cf29dcb6a29cff2045d1b6a15e7861f9fc8a0c645ac656220f0c3 AS runtime

COPY apps/broker/build/install/broker /app

USER 65532:65532
EXPOSE 8081

ENTRYPOINT ["java", "-cp", "/app/lib/*", "no.kartverket.matrikkel.broker.MainKt"]
