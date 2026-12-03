package kafka;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfSystemProperty(named = "kafka.integration", matches = "true")
class KafkaIntegrationTest {
    @Test void sendAndConsumeFromReplicatedTopic() throws Exception {
        KafkaSettings settings = new KafkaSettings();
        String topic = "test-" + UUID.randomUUID();
        Properties adminProperties = new Properties();
        adminProperties.put("bootstrap.servers", settings.bootstrap);
        adminProperties.put("request.timeout.ms", "10000");
        try (AdminClient admin = AdminClient.create(adminProperties)) {
            boolean created = false;
            try {
                admin.createTopics(Collections.singleton(new NewTopic(topic, 3, (short) 3))).all().get(30, TimeUnit.SECONDS);
                created = true;
                var partitions = admin.describeTopics(Collections.singleton(topic)).allTopicNames().get(30, TimeUnit.SECONDS)
                        .get(topic).partitions();
                assertEquals(3, partitions.size());
                partitions.forEach(partition -> assertEquals(3, partition.replicas().size()));
                try (KafkaProducer<String, String> producer = new KafkaProducer<>(settings.producerProperties())) {
                    Producer.send(producer, topic, "integration-message");
                }
                Properties consumerProperties = settings.consumerProperties();
                consumerProperties.put("group.id", "test-" + UUID.randomUUID());
                consumerProperties.put("default.api.timeout.ms", "15000");
                try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProperties)) {
                    consumer.subscribe(Collections.singleton(topic));
                    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                    long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
                    int count = 0;
                    try (PrintStream output = new PrintStream(bytes)) {
                        while (count == 0 && System.nanoTime() < deadline) {
                            count += Consumer.pollAndCommit(consumer, Duration.ofSeconds(1), output);
                        }
                    }
                    assertEquals(1, count);
                    assertTrue(bytes.toString().contains("integration-message"));
                }
            } finally {
                if (created) admin.deleteTopics(Collections.singleton(topic)).all().get(30, TimeUnit.SECONDS);
            }
        }
    }
}
