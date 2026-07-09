package com.example.retrylab.downstream;

import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Thread-safe simulation state shared between DownstreamController (serves responses)
 * and ScenarioService (configures what to return).
 */
@Component
public class SimulationState {

    private final Queue<Integer> statusQueue = new ConcurrentLinkedQueue<>();
    private volatile int defaultStatus = 200;
    private volatile int delayMs = 0;
    private final AtomicLong callCount = new AtomicLong();

    public void configure(List<Integer> sequence, int defaultStatus, int delayMs) {
        statusQueue.clear();
        if (sequence != null) statusQueue.addAll(sequence);
        this.defaultStatus = defaultStatus > 0 ? defaultStatus : 200;
        this.delayMs = delayMs;
        callCount.set(0);
    }

    public int nextStatus() {
        Integer next = statusQueue.poll();
        return next != null ? next : defaultStatus;
    }

    public long incrementAndGetCallCount() {
        return callCount.incrementAndGet();
    }

    public int getDelayMs() { return delayMs; }
    public int getDefaultStatus() { return defaultStatus; }
    public long getCallCount() { return callCount.get(); }
    public int getQueueSize() { return statusQueue.size(); }
}
