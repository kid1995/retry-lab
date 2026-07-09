package de.elpa.lab.retry.scenario;

import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/scenario")
public class ScenarioController {

    private final ScenarioService service;

    public ScenarioController(ScenarioService service) {
        this.service = service;
    }

    /**
     * Shows a single HTTP 503. With retry enabled (default), the native Retryer
     * retries transparently. Restart with --spring.profiles.active=no-retry to see
     * the pre-ELPA4-159 baseline (Retryer.NEVER_RETRY) — check "actual_attempts".
     */
    @GetMapping("/503")
    public Map<String, Object> scenario503() { return service.run503(); }

    /** Shows: retry recovers from 503 → 503 → 200 (only when retry.enabled=true) */
    @GetMapping("/recovery")
    public Map<String, Object> recovery() { return service.runRecovery(); }

    /** Shows: all attempts exhausted — observe elapsed ≈ 3T+backoff (if retry enabled) */
    @GetMapping("/exhaustion")
    public Map<String, Object> exhaustion() { return service.runExhaustion(); }

    /** Shows: timeout (T) contributes to 3T+backoff total (if retry enabled) */
    @GetMapping("/slow")
    public Map<String, Object> slow(@RequestParam(defaultValue = "2000") int downstreamDelayMs) {
        return service.runSlowDownstream(downstreamDelayMs);
    }

    /** Shows formula table for chain depth N */
    @GetMapping("/formula/{depth}")
    public Map<String, Object> formula(@PathVariable int depth) { return service.calculateFormula(depth); }

    /** Shows call amplification: maxAttempts^(depth-1) calls to deepest node */
    @GetMapping("/storm/{depth}")
    public Map<String, Object> storm(@PathVariable int depth) { return service.calculateStorm(depth); }

    /** Triggers scenario via Kafka — shows Kafka consumer thread blocking during retry */
    @PostMapping("/kafka/trigger")
    public Map<String, Object> kafkaTrigger(@RequestBody Map<String, Object> payload) {
        return service.triggerViaKafka(payload);
    }
}
