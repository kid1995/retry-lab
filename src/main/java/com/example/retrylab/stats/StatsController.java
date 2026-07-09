package com.example.retrylab.stats;

import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/stats")
public class StatsController {

    private final CallStats stats;

    public StatsController(CallStats stats) {
        this.stats = stats;
    }

    @GetMapping
    public Map<String, Object> getStats() {
        return stats.snapshot();
    }

    @DeleteMapping
    public Map<String, Object> reset() {
        stats.reset();
        return Map.of("reset", true);
    }
}
