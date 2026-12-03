package kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ProducerCallback {
    private static final Logger LOG = LoggerFactory.getLogger(ProducerCallback.class);

    public static void main(String[] args) throws Exception {
        KafkaSettings settings = new KafkaSettings();
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(settings.producerProperties())) {
            producer.send(new ProducerRecord<>(settings.topic, "This is my second message"), (metadata, error) -> {
                if (error != null) LOG.error("Failed to send record", error);
                else LOG.info("Sent to {} partition {} offset {}", metadata.topic(), metadata.partition(), metadata.offset());
            }).get();
        }
    }
}
