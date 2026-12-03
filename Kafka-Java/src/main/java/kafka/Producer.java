package kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import java.util.concurrent.ExecutionException;

public class Producer {
    static RecordMetadata send(org.apache.kafka.clients.producer.Producer<String, String> producer,
                               String topic, String value) throws ExecutionException, InterruptedException {
        return producer.send(new ProducerRecord<>(topic, value)).get();
    }

    public static void main(String[] args) throws Exception {
        KafkaSettings settings = new KafkaSettings();
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(settings.producerProperties())) {
            send(producer, settings.topic, "This is my first message");
        }
    }
}
