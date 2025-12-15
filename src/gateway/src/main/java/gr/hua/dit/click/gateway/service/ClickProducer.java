package gr.hua.dit.click.gateway.service;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;

import gr.hua.dit.click.gateway.config.KafkaConfig;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.Map;

/**
 * Click producer.
 */
@Component
public class ClickProducer {

    private static final Logger LOGGER = LoggerFactory.getLogger(ClickProducer.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final String topic;
    private final ObjectMapper objectMapper;

    public ClickProducer(final KafkaTemplate<String, String> kafkaTemplate,
                         @Value("${application.topics.click}") final String topic,
                         final ObjectMapper objectMapper) {
        if (kafkaTemplate == null) throw new NullPointerException();
        if (topic == null) throw new NullPointerException();
        if (topic.isBlank()) throw new IllegalArgumentException();
        if (objectMapper == null) throw new NullPointerException();
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
        this.objectMapper = objectMapper;
    }

    private void doProduce(final String jsonString) throws Exception {
        // @future Validation
        //   In a real system, user input should be validated before producing events.

        // @future Anti-cheat
        //   Rate limiting or signature checks would typically live at the edge, not inside the producer.

        // @future Performance
        //   Parsing JSON has a cost. For this demo, clarity is preferred over micro-optimizations.

        final Map<String, Object> jsonMap = this.objectMapper.readValue(jsonString, new TypeReference<>() {});
        final String user = (String) jsonMap.get("user");

        // Stable, deterministic key:
        // the same user always maps to the same bucket,
        // enabling parallelism while preserving per-user ordering.
        final String key = "bucket-" + (Math.abs(user.hashCode()) % KafkaConfig.PARALLELISM_FACTOR);

        this.kafkaTemplate.send(this.topic, key, jsonString);
    }

    public void produce(final String jsonString) {
        try {
            this.doProduce(jsonString);
        } catch (Exception ex) {
            LOGGER.error("Failed to produce message {}", jsonString); // @future It is unsafe to print the full payload.
        }
    }
}
