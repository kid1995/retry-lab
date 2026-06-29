package de.elpa.lab.retry.kafka;

import de.elpa.lab.retry.downstream.DownstreamAdapter;
import de.elpa.lab.retry.downstream.SimulationState;
import de.elpa.lab.retry.stats.CallStats;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Component;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/**
 * Kafka scenario via Spring Cloud Stream (functional model, like hint's HintAdapter):
 *   - producer  → StreamBridge.send("scenarioOut-out-0", ...)
 *   - consumer  → @Bean Consumer<String> scenarioIn() (spring.cloud.function.definition)
 * Active only when a binder (StreamBridge) is on the context — keeps the lab runnable without Kafka.
 */
@Component
@ConditionalOnBean(StreamBridge.class)
public class KafkaScenario {

    private static final Logger log = LoggerFactory.getLogger(KafkaScenario.class);
    private static final String OUT_BINDING = "scenarioOut-out-0";

    private final StreamBridge streamBridge;
    private final DownstreamAdapter downstreamAdapter;
    private final SimulationState simulationState;
    private final CallStats stats;
    private final ObjectMapper objectMapper;

    public KafkaScenario(StreamBridge streamBridge,
                         DownstreamAdapter downstreamAdapter,
                         SimulationState simulationState,
                         CallStats stats,
                         ObjectMapper objectMapper) {
        this.streamBridge = streamBridge;
        this.downstreamAdapter = downstreamAdapter;
        this.simulationState = simulationState;
        this.stats = stats;
        this.objectMapper = objectMapper;
    }

    public void sendScenario(Map<String, Object> payload) {
        // Jackson 3: writeValueAsString throws unchecked JacksonException → no checked catch needed
        String message = objectMapper.writeValueAsString(payload);
        streamBridge.send(OUT_BINDING, message);
        log.info("📨 Sent Kafka message → binding={}: {}", OUT_BINDING, message);
    }

    @Bean
    public Consumer<String> scenarioIn() {
        return message -> {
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
        };
    }
}
