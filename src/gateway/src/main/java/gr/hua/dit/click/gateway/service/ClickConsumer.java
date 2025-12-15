package gr.hua.dit.click.gateway.service;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.concurrent.ConcurrentHashMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Click consumer (not a strict "per-minute" boundary - it's more like an eventually consistent rolling buffer).
 */
@Component
public class ClickConsumer {

    private static final Logger LOGGER = LoggerFactory.getLogger(ClickConsumer.class);

    private static final int INITIAL_CAPACITY = 100;

    private final ObjectMapper objectMapper;
    private final ConcurrentHashMap<String, UserData> userDataMap;

    public ClickConsumer(final ObjectMapper objectMapper) {
        if (objectMapper == null) throw new NullPointerException();
        this.objectMapper = objectMapper;
        this.userDataMap = new ConcurrentHashMap<>(INITIAL_CAPACITY);
    }

    private void handleMessage(final String json) throws Exception {
        final JsonNode jsonRoot = this.objectMapper.readTree(json);
        final String user = jsonRoot.get("user").asText();
        final long count = jsonRoot.get("count").asLong();
        final double ping = jsonRoot.get("ping").asDouble();
        final UserData userData = new UserData(user, count, ping);
        this.userDataMap.put(user, userData);
    }

    @KafkaListener(topics = "${application.topics.total}", groupId = "gateway")
    public void onMessage(final String message) {
        try {
            this.handleMessage(message);
        } catch (Exception ex) {
            LOGGER.error("Failed to handle message {}", message, ex);
        }
    }

    @Scheduled(cron = "50 1/2 * * * *")
    public void reset() throws Exception {
        this.userDataMap.clear();
    }

    public String getUserDataLog() {
        final ArrayList<UserData> userDataArrayList = new ArrayList<>(this.userDataMap.values());
        userDataArrayList.sort(Comparator.comparingLong(UserData::count).reversed());
        final StringBuilder sb = new StringBuilder();
        sb.append("<table><tbody>");
        int count = 1;
        for (final UserData userData : userDataArrayList) {
            sb.append("<tr>")
                .append("<td>").append(count).append("</td>")
                .append("<td>").append(userData.user()).append("</td>")
                .append("<td>").append(userData.count()).append("</td>")
                .append("<td><small>").append(String.format("%.2f", userData.ping())).append(" ms</small></td>")
                .append("</tr>");
            count++;
        }
        sb.append("</tbody></table>");
        return sb.toString();
    }
}
