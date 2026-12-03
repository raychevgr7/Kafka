package kafka;

import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import java.io.PrintStream;
import java.time.Duration;
import java.util.Collections;

public class Consumer {
    static int pollAndCommit(org.apache.kafka.clients.consumer.Consumer<String, String> consumer,
                             Duration timeout, PrintStream output) {
        ConsumerRecords<String, String> records = consumer.poll(timeout);
        records.forEach(record -> output.printf("Consumer Record:(%s, %s, %d, %d)%n",
                record.key(), record.value(), record.partition(), record.offset()));
        if (!records.isEmpty()) consumer.commitSync();
        return records.count();
    }

    public static void main(String[] args) {
        KafkaSettings settings = new KafkaSettings();
        int maxIdlePolls = Integer.getInteger("kafka.maxIdlePolls", 100);
        if (maxIdlePolls < 1) throw new IllegalArgumentException("kafka.maxIdlePolls must be positive");
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(settings.consumerProperties())) {
            consumer.subscribe(Collections.singletonList(settings.topic));
            int idle = 0;
            while (idle < maxIdlePolls) {
                idle = pollAndCommit(consumer, Duration.ofSeconds(1), System.out) == 0 ? idle + 1 : 0;
            }
        }
        System.out.println("DONE");
    }
}
