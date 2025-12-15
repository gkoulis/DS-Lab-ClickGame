package gr.hua.dit.click.gateway.config;

import org.apache.kafka.clients.admin.NewTopic;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaAdmin;

/**
 * Kafka Configuration.
 */
@Configuration
public class KafkaConfig {

    public static final int PARALLELISM_FACTOR = 4; // It must be >= partitions.

    @Bean
    public KafkaAdmin.NewTopics topics() {
        return new KafkaAdmin.NewTopics(
            new NewTopic("user_click", PARALLELISM_FACTOR, (short) 1),
            new NewTopic("user_click_total", 1, (short) 1)
        );
    }
}
