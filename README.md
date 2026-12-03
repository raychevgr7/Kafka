# Apache Kafka Java Training Project

A personal training project exploring Apache Kafka with Java producers, consumers, and Docker Compose. It is presented as a portfolio example of learning event streaming and Kafka fundamentals.

## What it demonstrates

- Publishing messages with a Kafka producer and handling callbacks
- Consuming records as part of a consumer group and committing offsets
- Running a local Kafka broker, ZooKeeper, and Kafka UI with Docker Compose
- An original multi-broker configuration retained as an experimental exercise

## Requirements

- Java 11 or newer and Maven
- Docker with Docker Compose
- Available local ports 9092 and 8080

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

The examples use `localhost:9092` and `topicOne`. The consumer reads from the beginning for a new group and stops after approximately 100 seconds without messages. Existing group offsets are retained while the broker data exists, so rerunning the same group may not display previously consumed messages.

Stop the services from the project root with `docker compose -f Kafka/docker-compose.yml down`. The setup is for experimentation; broker data is not configured for long-term persistence.

## Project structure and limitations

```text
Kafka-Java/             Java producer and consumer examples
Kafka/                  Local single-broker Docker Compose setup
multi-broker-cluster/   Original multi-broker experiment
```

The multi-broker Compose file is preserved as an unverified historical exercise; its original hostnames, listeners, and image tags require review before use. The original training document and generated ZooKeeper data are not included.
