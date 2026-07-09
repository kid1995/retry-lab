package com.example.retrylab.downstream;

import com.example.retrylab.stats.CallStats;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/downstream")
public class DownstreamController {

    private static final Logger log = LoggerFactory.getLogger(DownstreamController.class);

    private final SimulationState state;
    private final CallStats stats;

    public DownstreamController(SimulationState state, CallStats stats) {
        this.state = state;
        this.stats = stats;
    }

    @PostMapping("/configure")
    public Map<String, Object> configure(@RequestBody SimConfig config) {
        state.configure(config.sequence(), config.defaultStatus(), config.delayMs());
        log.info("⚙️  Downstream configured: sequence={}, default={}, delay={}ms",
                config.sequence(), config.defaultStatus(), config.delayMs());
        return Map.of(
                "configured", true,
                "queue_size", state.getQueueSize(),
                "default_status", state.getDefaultStatus(),
                "delay_ms", state.getDelayMs()
        );
    }

    @GetMapping("/response")
    public ResponseEntity<String> respond() throws InterruptedException {
        long callNo = state.incrementAndGetCallCount();
        int delay = state.getDelayMs();
        if (delay > 0) {
            log.info("⏳ [downstream call #{}] Sleeping {}ms (simulating slow upstream)", callNo, delay);
            Thread.sleep(delay);
        }
        int status = state.nextStatus();
        stats.recordDownstreamCall(status);
        log.info("📤 [downstream call #{}] → HTTP {}", callNo, status);

        if (status == 200) {
            String id = "SIM-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
            return ResponseEntity.ok("{\"id\":\"" + id + "\"}");
        }
        return ResponseEntity.status(status)
                .body("{\"error\":\"Simulated " + status + "\",\"call\":" + callNo + "}");
    }

    @GetMapping("/status")
    public Map<String, Object> status() {
        return Map.of(
                "total_calls", state.getCallCount(),
                "queue_remaining", state.getQueueSize(),
                "default_status", state.getDefaultStatus(),
                "delay_ms", state.getDelayMs()
        );
    }

    @DeleteMapping("/reset")
    public Map<String, Object> reset() {
        state.configure(List.of(), 200, 0);
        return Map.of("reset", true);
    }

    public record SimConfig(List<Integer> sequence, int defaultStatus, int delayMs) {}
}
