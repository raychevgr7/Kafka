package kafka;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.time.Duration;
import java.util.Collections;
import static org.junit.jupiter.api.Assertions.*;

class KafkaExamplesTest {
    @Test void producerSendsToConfiguredTopic() throws Exception {
        try (MockProducer<String, String> producer = new MockProducer<>(true, new StringSerializer(), new StringSerializer())) {
            Producer.send(producer, "test-topic", "hello");
            assertEquals(1, producer.history().size());
            assertEquals("test-topic", producer.history().get(0).topic());
            assertEquals("hello", producer.history().get(0).value());
        }
    }

    @Test void consumerPrintsStringKeyAndCommits() {
        TopicPartition partition = new TopicPartition("test-topic", 0);
        try (MockConsumer<String, String> consumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST)) {
            consumer.assign(Collections.singleton(partition));
            consumer.updateBeginningOffsets(Collections.singletonMap(partition, 0L));
            consumer.addRecord(new ConsumerRecord<>("test-topic", 0, 0, "key", "hello"));
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            assertEquals(1, Consumer.pollAndCommit(consumer, Duration.ZERO, new PrintStream(bytes)));
            assertTrue(bytes.toString().contains("key, hello"));
            assertEquals(1, consumer.committed(Collections.singleton(partition)).get(partition).offset());
        }
    }
}
