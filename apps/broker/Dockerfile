FROM dhi.io/eclipse-temurin:25.0.5.8.1.2-alpine3.24@sha256:c7d9c7caa81a80a830898429dae15527e0df9c7e45ee24400e4ab46cad9b3dd5 AS runtime

COPY apps/broker/build/install/broker /app

USER 65532:65532
EXPOSE 8081

ENTRYPOINT ["java", "-cp", "/app/lib/*", "no.kartverket.matrikkel.broker.MainKt"]
