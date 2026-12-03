# Apache Kafka Java Training Project

A personal training project exploring Apache Kafka with Java producers, consumers, and Docker Compose. It is presented as a portfolio example of learning event streaming and Kafka fundamentals.

## What it demonstrates

- Publishing messages with a Kafka producer and handling callbacks
- Consuming records as part of a consumer group and committing offsets
- Running a local Kafka broker, ZooKeeper, and Kafka UI with Docker Compose
- Running a three-broker cluster and creating replicated topics

## Requirements

- Java 11 or newer and Maven
- Docker with Docker Compose
- Available local ports 9092 and 8080 for the single-broker setup; 19091–19093 for the multi-broker setup

## Start the local broker

From the project root:

```bash
docker compose -f Kafka/docker-compose.yml up -d
docker compose -f Kafka/docker-compose.yml exec broker kafka-topics --bootstrap-server broker:29092 --create --if-not-exists --topic topicOne --partitions 1 --replication-factor 1
```

Kafka may need a little time to start; retry topic creation if it is not ready yet. Kafka UI is available at http://localhost:8080. The services use plaintext connections and are intended only for local training.

## Build and run the Java examples

```bash
cd Kafka-Java
mvn compile
mvn exec:java -Dexec.mainClass=kafka.Producer
mvn exec:java -Dexec.mainClass=kafka.ProducerCallback
mvn exec:java -Dexec.mainClass=kafka.Consumer
```

By default the examples use `localhost:9092`, `topicOne`, and consumer group `training-group`. Override them with Java system properties, for example:

```bash
mvn exec:java -Dexec.mainClass=kafka.Consumer -Dkafka.bootstrap=localhost:19091,localhost:19092,localhost:19093 -Dkafka.topic=demo -Dkafka.group=my-group
```

Use the same `kafka.bootstrap` and `kafka.topic` properties with either producer. The consumer reads from the beginning for a new group and stops after approximately 100 seconds without messages; change this with `-Dkafka.maxIdlePolls=...`. Allow time for the group to join before treating an idle exit as evidence that no messages exist. Existing group offsets are retained while the broker data exists, so rerunning the same group may not display previously consumed messages.

## Three-broker cluster

From the project root, start the cluster and create a topic with three partitions and three replicas:

```bash
docker compose -f multi-broker-cluster/docker-compose.yml up -d
docker compose -f multi-broker-cluster/docker-compose.yml exec kafka1 kafka-topics --bootstrap-server kafka1:29092 --create --if-not-exists --topic demo --partitions 3 --replication-factor 3
```

Wait for all three brokers to start before creating the topic. The Java clients connect from the host via `localhost:19091,localhost:19092,localhost:19093`. This local setup uses one ZooKeeper node and is for training, not a production or highly available ZooKeeper deployment.

## Tests

Run the producer and consumer unit tests without a broker:

```bash
cd Kafka-Java
mvn test
```

For the integration test, start the three-broker cluster first, then run:

```bash
mvn test -Dkafka.integration=true -Dkafka.bootstrap=localhost:19091,localhost:19092,localhost:19093
```

The integration test creates a uniquely named replicated topic, sends and consumes a message, then deletes that topic. It requires a disposable local cluster and does not delete other topics.

Stop either setup from the project root with `docker compose -f Kafka/docker-compose.yml down` or `docker compose -f multi-broker-cluster/docker-compose.yml down`. These setups are for experimentation; broker data is not configured for long-term persistence.

## Project structure and limitations

```text
Kafka-Java/             Java producer and consumer examples
Kafka/                  Local single-broker Docker Compose setup
multi-broker-cluster/   Three-broker Docker Compose setup
```

The original training document and generated ZooKeeper data are not included. The ZooKeeper-based examples retain the project's original architecture; they are local training configurations, not a recommendation for new production deployments.
