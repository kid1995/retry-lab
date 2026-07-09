package com.example.retrylab.kafka;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.example.retrylab.downstream.DownstreamAdapter;
import com.example.retrylab.downstream.SimulationState;
import com.example.retrylab.stats.CallStats;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@Component
@ConditionalOnBean(KafkaTemplate.class)
public class KafkaScenario {

    private static final Logger log = LoggerFactory.getLogger(KafkaScenario.class);
    private static final String TOPIC = "retry-lab-scenarios";

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final DownstreamAdapter downstreamAdapter;
    private final SimulationState simulationState;
    private final CallStats stats;
    private final ObjectMapper objectMapper;

    public KafkaScenario(KafkaTemplate<String, String> kafkaTemplate,
                         DownstreamAdapter downstreamAdapter,
                         SimulationState simulationState,
                         CallStats stats,
                         ObjectMapper objectMapper) {
        this.kafkaTemplate = kafkaTemplate;
        this.downstreamAdapter = downstreamAdapter;
        this.simulationState = simulationState;
        this.stats = stats;
        this.objectMapper = objectMapper;
    }

    public void sendScenario(Map<String, Object> payload) {
        try {
            String message = objectMapper.writeValueAsString(payload);
            kafkaTemplate.send(TOPIC, message);
            log.info("📨 Sent Kafka message → topic={}: {}", TOPIC, message);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Failed to serialize Kafka message", e);
        }
    }

    @KafkaListener(topics = TOPIC, groupId = "retry-lab")
    public void consume(String message) {
        log.info("📥 Received Kafka message: {}", message);
        long start = System.currentTimeMillis();
        try {
            Map<String, Object> payload = objectMapper.readValue(message, new TypeReference<>() {});
            String scenario = (String) payload.getOrDefault("scenario", "with-retry");
            int failCount = ((Number) payload.getOrDefault("failCount", 2)).intValue();
            int delayMs = ((Number) payload.getOrDefault("delayMs", 0)).intValue();

            if ("no-retry".equals(scenario)) {
                simulationState.configure(List.of(), 503, delayMs);
                log.info("🎬 Kafka scenario: NO-RETRY (expecting immediate failure)");
                downstreamAdapter.callWithoutRetry("KAFKA-NO-RETRY");
            } else {
                List<Integer> seq = new ArrayList<>();
                for (int i = 0; i < failCount; i++) seq.add(503);
                simulationState.configure(seq, 200, delayMs);
                log.info("🎬 Kafka scenario: WITH-RETRY ({}x 503 then 200)", failCount);
                String result = downstreamAdapter.callWithRetry("KAFKA-WITH-RETRY");
                log.info("🏁 Kafka scenario completed in {}ms: {}", System.currentTimeMillis() - start, result);
            }
        } catch (Exception e) {
            long elapsed = System.currentTimeMillis() - start;
            log.error("💥 Kafka scenario FAILED after {}ms — {}", elapsed, e.getMessage());
            // Production: publish to DLT instead of blocking thread further
        }
    }
}
