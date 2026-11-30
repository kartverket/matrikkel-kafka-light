# matrikkel-kafka-light

Matrikkel-kafka-light is simplified [Apache Kafka](https://kafka.apache.org/) recreation. 
Created because a capability similar to what Kafka offers was needed, but no official support existed within the organization.

The applications and libraries in this project are created to make it easy to migrate to official Kafka on a later stage.
The API's are therefore quite similar, though several simplifications are done. E.g the project does not support partitions etc.


## Overview

The project consists of a broker application, and a client library. 

```mermaid
flowchart TD
MessageProducer --Publish message--> Broker
MessageConsumer --Fetch messages--> Broker
```

### The Broker
 
All **topics** are defined in the [TopicsCatalog](apps/broker/src/main/kotlin/no/kartverket/matrikkel/broker/config/Configuration.kt).

### Producing records

To produce records it is recommended to use the [MessageProducer](libs/client/src/main/kotlin/no/kartverket/matrikkel/kafkaclient/MessageProducer.kt).

```kotlin
val config = MessageProducer.Config(
    server = Url("http://server.url"),                  // URL to the broker
    topic = "my-topic",                                 // Topic for the records being produced
    keySerializer = StringSerde,                        // Serde for the record key
    valueSerializer = StringSerde,                      // Serde for the record payload
    correlationIdProvider = { "random correlationId" }, 
    bufferSize = 100,                                   // Number of records to buffer before forcing a publish call to the broker
    linger = 100.milliseconds,                          // Maximum amount of time to wait before a message is sent to the broker
    maxRetries = 5                                      // Retries if publishing fails
)

val producer = MessageProducer.Impl(config)

repeat(1000) { i ->
    producer.send(
        ProducerRecord(
            key = "key-${i}",
            value = "value-${i}"
        )
    )
}
```

`send` works asynchronously and will batch `bufferSize` of records, or wait `linger` before trying to publish records.
If, at any point, you need to know that a message has been sent successfully you can use the returned `CompletableDeferred<Unit>`.

```kotlin
val result = producer.send(
    ProducerRecord(
        key = "key-${i}",
        value = "value-${i}"
    )
)

result.invokeOnCompletion { error: Throwable? ->
    if (error == null) println("Message sent OK")
    else println("Message not sent: $error")
}
```

```mermaid
sequenceDiagram
    participant P as Producer
    participant S as Service
    participant DB as PostgreSQL

    P->>S: POST /topics/{topic}/publish
    S->>S: Authenticate + authorize
    S->>S: Validate topic + tombstone rules
    critical Publish transaction
        S->>DB: Check duplicate by identity + topic + idempotencyKey
        DB-->>S: No existing record
        S->>DB: Acquire transaction-scoped advisory lock for topic
        S->>DB: Read max retained sequence for topic
        S->>DB: Insert record with next sequence
    end
    S-->>P: 200 with sequence + publishedAt
```

### Consuming records

To consume records it is recommended to use the [MessageConsumer](libs/client/src/main/kotlin/no/kartverket/matrikkel/kafkaclient/MessageConsumer.kt).

```kotlin
val config = MessageConsumer.Config(
    server = Url("http://server.url"),                  // URL to the broker
    topic = "my-topic",                                 // Topic for the records being produced
    keySerializer = StringSerde,                        // Serde for the record key
    valueSerializer = StringSerde,                      // Serde for the record payload
    correlationIdProvider = { "random correlationId" },
    maxRetries = 5,                                     // HTTP retries to poll/commit records
    consumerGroup = "test-group",                       // E.g the application name
    instanceId = "test-instance-id",                    // E.g the pod. Should be unique for each consumerGroup
    timeout = 10.seconds,                               // Amount of time to wait if the consumer does not have a active lease
    maxRecords = 100,                                   // Max number of records to retrieve in each request to the broker 
    initialOffsetPolicy = InitialOffsetPolicy.EARLIEST, // Sets initial offset for the consumerGroup if it hasnt already been set.
)

val consumer = MessageConsumer.Impl(config)

while (true) {
    val result: ConsumerRecords<String, String> = consumer.poll() // Supports overrides for `maxRecords` and `timeout`
    val records = result.records
    
    if (records.isEmpty()) {
        delay(10.seconds)
        continue
    }
    
    for (record in records) {
        println("Got record ${record.key} (${record.sequence}): ${record.value}")
    }
    
    consumer.commitSync()
}
```

```mermaid
sequenceDiagram
    participant C as Consumer
    participant S as Service
    participant DB as PostgreSQL

    C->>S: POST /topics/{topic}/poll
    critical Poll transaction
        S->>DB: Renew or acquire lease
        S->>DB: Read records with sequence > committedOffset
    end
    S-->>C: 200 with records + leaseToken

    C->>C: Process records in sequence order

    C->>S: POST /topics/{topic}/commit<br/>leaseToken, sequence
    critical Commit transaction
        S->>DB: Validate lease token
        S->>DB: Advance committed offset if valid
        S->>DB: Renew lease
    end
    S-->>C: 200 success
```

If the lease is held by another instance from your consumers consumerGroup it will receive an http 423 Locked. 
This status-code is handled by the `MessageConsumer` itself. 

```mermaid
sequenceDiagram
    participant C1 as Consumer Pod 1
    participant C2 as Consumer Pod 2
    participant S as Service
    participant DB as PostgreSQL

    C1->>S: POST /topics/{topic}/poll
    critical Poll transaction
        S->>DB: Acquire or renew lease
        S->>DB: Read records with sequence > committedOffset
    end
    S-->>C1: 200 with leaseToken L1

    C2->>S: POST /topics/{topic}/poll
    critical Poll transaction
        S->>DB: Attempt lease acquisition
        DB-->>S: Lease held by another instance
    end
    S-->>C2: 423 Locked

    C1->>C1: Crashes or stops renewing lease
    S->>DB: Lease expires

    C2->>S: POST /topics/{topic}/poll
    critical Poll transaction
        S->>DB: Overwrite expired lease
        S->>DB: Read from last committed offset + 1
    end
    S-->>C2: 200 with new leaseToken L2

    C1->>S: POST /topics/{topic}/commit with stale L1
    critical Commit transaction
        S->>DB: Validate stale lease token
        DB-->>S: Lease no longer valid
    end
    S-->>C1: 423 Locked
```

#### Seeking

`seek(sequence)` moves the committed offset of the consumer group, so the next `poll` returns records with `sequence > sequence`.

* If the consumer holds a lease (it has polled), the seek is done within that lease, the same way only the partition owner can seek in Kafka.
  If the lease is no longer valid the broker responds with `423 Locked`, and the consumer drops its lease token.
* If the consumer does not hold a lease, the seek is only allowed when no other instance holds an active lease for the consumer group. Otherwise the broker responds with `423 Locked`.

E.g. to read the whole topic on startup, also on first use of a consumer group:

```kotlin
consumer.pollOrThrow()   // Acquires the lease, and creates the offset on first use
consumer.seekOrThrow(0)  // Rewinds within our own lease

while (true) {
    val records = consumer.pollOrThrow().records
    if (records.isEmpty()) break
    records.forEach { println("Got record ${it.key} (${it.sequence}): ${it.value}") }
    consumer.commitSyncOrThrow()
}
```

#### Releasing the lease

`close()` releases the lease held by the consumer, so another instance (e.g. the replacement pod during a rolling deploy) can acquire it, or seek, immediately instead of waiting for the lease to expire.
Releasing is best effort: if it fails, the lease expires after `leaseTime`. The lease can also be released explicitly with `release()`/`releaseOrThrow()`.

## Cleanup / compaction
Topics can opt in to cleanup with `Topic.deletionPolicy` and `Topic.compactionPolicy`. The default is empty, so nothing is deleted.

```kotlin
Topic(
    name = "MY_TOPIC",
    acl = ...,
    compactionPolicy = CleanupPolicy.Compact(minCompactionLag = 24.hours, tombstoneRetention = 24.hours) // defaults
    deletionPolicy = CleanupPolicy.Delete(retention = 30.days)
)
```
All durations must be positive.

Every `cleanup.interval` (default 10 minutes) the broker cleans each topic with a policy. The latest record on a topic is never deleted.

- `Delete` removes records older than `retention`.
- `Compact` removes records that have a newer record with the same key, and tombstones (null payload) older than `tombstoneRetention`. Records younger than `minCompactionLag` are not compacted.

Metrics: `records_deleted{topic,policy="compact"|"delete"}` (counter)

## Dropping a topic
Everything stored for a topic (records, consumer offsets and consumer leases) can be deleted with the `drop_topic` sql-function
(created in [V1_4__drop-topic.sql](apps/broker/src/main/resources/db/migration/V1_4__drop-topic.sql)):

```sql
select * from drop_topic('MY_TOPIC');
-- deleted_records | deleted_consumer_offsets | deleted_consumer_leases
```

Only the owner of the function (the admin user, `DB_ADMIN_USERNAME`, which runs the migrations) and superusers can execute it; the broker's `DB_USER` cannot.

It is intended for two cases only, and is **not** a way to clean up or reset a topic in normal operation (use cleanup policies or seek for that):
- **Removing a topic:** clean up what is left in the database after the topic is removed from `TopicCatalog`.
- **Rebuilding a topic:** empty it so that all data can be published again from scratch (e.g. a full reload in a test environment).

It runs in a single transaction and takes the same lock as publishing, so in-flight publishes to the topic finish before (or start after) the delete.
The function only touches the database, so stop the topic's producers and consumers first.
The next publish starts the topic again at sequence 1, and consumers get a new offset based on their `InitialOffsetPolicy`.
Consumers still holding a lease will get `423 Locked` on their next commit/heartbeat since the lease is gone.

## Client protocol version
The client sends `User-Agent: kafka-light-client/<PROTOCOL_VERSION>` on every request.
`PROTOCOL_VERSION` (in [Protocol.kt](libs/client/src/main/kotlin/no/kartverket/matrikkel/kafkaclient/Protocol.kt)) is the version of the wire protocol,
not the artifact version, and is only bumped when the client-broker API changes.

It is informational only and never enforced. The broker logs the `User-Agent` as-is in `UserAgent` (`unknown` if missing),
and counts requests in `client_requests_total{user_agent}`, which can be used to see whether outdated clients are still in use.
Only values matching `kafka-light-client/<number>` are used as label; anything else is reported as `unknown`.

## Running locally
Starting the broker locally is done by running [RunLocally](apps/broker/src/test/kotlin/no/kartverket/matrikkel/broker/RunLocally.kt).
It supports two modes (decided by which `.env` file it loads);
- local-h2.env, if you only need an ephemeral database.
- local-postgres.env, if you are running PostgreSQL on you machine
- ~~local-compose.env (only used by docker-compose)~~

Additionally, you may start both the broker and PostgreSQL using `./gradlew apps:broker:build && docker compose up --build`
(Only PostgreSQL: docker compose up -d postgres)

Verify that the application is up and running by visiting [http://localhost:8081/internal/isReady](http://localhost:8081/internal/isReady).