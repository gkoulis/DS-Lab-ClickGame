package gr.hua.dit.click.worker;

import com.fasterxml.jackson.jr.ob.JSON;

import org.apache.kafka.clients.consumer.ConsumerRecord;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Click {@code map}.
 */
@Component
public class ClickCounter {

    private static final Logger LOGGER = LoggerFactory.getLogger(ClickCounter.class);
    private static final int INITIAL_CAPACITY = 100;

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final String outputTopic;
    private final ConcurrentHashMap<String, AtomicLong> countByUser;
    private final ConcurrentHashMap<String, LatencyStats> latencyByUser;

    public ClickCounter(final KafkaTemplate<String, String> kafkaTemplate,
                        @Value("${application.topics.total}") final String outputTopic) {
        if (kafkaTemplate == null) throw new NullPointerException();
        if (outputTopic == null) throw new NullPointerException();
        if (outputTopic.isBlank()) throw new IllegalArgumentException();
        this.kafkaTemplate = kafkaTemplate;
        this.outputTopic = outputTopic;
        this.countByUser = new ConcurrentHashMap<>(INITIAL_CAPACITY);
        this.latencyByUser = new ConcurrentHashMap<>(INITIAL_CAPACITY);
    }

    private void handleMessage(final String inputJson, final long producerTS) throws Exception {
        final Map<String, Object> inputMap = JSON.std.mapFrom(inputJson);
        if (!inputMap.containsKey("user")) return;
        if (!inputMap.containsKey("clientTS")) return;
        final String user = (String) inputMap.get("user");
        // final long timestamp = (long) map.get("timestamp");
        final long count = this.countByUser.computeIfAbsent(user, k -> new AtomicLong(0)).incrementAndGet();
        final long clientTS = ((Number) inputMap.get("clientTS")).longValue();
        // Process only events whose client timestamp falls in an even UTC minute.
        if (!isEvenUtcMinute(clientTS)) {
            return;
        }
        // Includes client/server clock skew; illustrative, not a precise network latency.
        final long latencyMs = producerTS - clientTS;
        final LatencyStats latencyStats = this.latencyByUser.computeIfAbsent(user, u -> new LatencyStats());
        latencyStats.add(latencyMs);
        final double mean = latencyStats.mean();
        final String outputJson = JSON.std.asString(Map.of("user", user, "count", count, "ping", mean));
        this.kafkaTemplate.send(this.outputTopic, user, outputJson);
    }

    /**
     * {@code groupId} defines the consumer group.
     *
     * <p>
     * All consumers with the same groupId share the work:
     *  - each partition is processed by only one consumer in the group
     *  - adding consumers increases parallelism up to the number of partitions
     *
     * <p>
     * Using a different groupId would create an independent consumer that receives all messages (fan-out).
     *
     * <p>
     * Same as: {@code @Payload String message, @Header(KafkaHeaders.RECEIVED_TIMESTAMP) long producerTS}
     */
    @KafkaListener(topics = "${application.topics.click}", groupId = "workers")
    public void onMessage(final ConsumerRecord<String, String> record) {
        try {
            this.handleMessage(record.value(), record.timestamp());
        } catch (Exception ex) {
            LOGGER.error(
                "Failed to handle message key={} partition={} offset={}",
                record.key(),
                record.partition(),
                record.offset(),
                ex
            );
        }
    }

    @Scheduled(cron = "45 1/2 * * * *")
    public void resetState() {
        this.countByUser.clear();
        this.latencyByUser.clear();
        LOGGER.info("State cleared for next round");
    }

    private static boolean isEvenUtcMinute(final long epochMillis) {
        final long minutesSinceEpoch = epochMillis / 60_000;
        return (minutesSinceEpoch % 2) == 0;
    }

    private static final class LatencyStats {
        final AtomicLong totalLatencyMs = new AtomicLong(0);
        final AtomicLong count = new AtomicLong(0);

        void add(final long latencyMs) {
            this.totalLatencyMs.addAndGet(latencyMs);
            this.count.incrementAndGet();
        }

        double mean() {
            return this.totalLatencyMs.get() / (double) this.count.get();
        }
    }
}
