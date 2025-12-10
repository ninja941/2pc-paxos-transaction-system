package com.distributedsystems.paxos.service;

import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Tracks simple throughput/latency metrics from the client side.
 * Metrics are reset on /admin/flush.
 */
@Component
public class PerformanceTracker {
    private final AtomicLong startMillis = new AtomicLong(0);
    private final AtomicLong samples = new AtomicLong();
    private final AtomicLong successSamples = new AtomicLong();
    private final AtomicLong totalLatencyMillis = new AtomicLong();
    private final List<Long> latencySamples = Collections.synchronizedList(new ArrayList<>());

    public void reset() {
        startMillis.set(0);
        samples.set(0);
        successSamples.set(0);
        totalLatencyMillis.set(0);
        latencySamples.clear();
    }

    public void record(long latencyMillis, boolean success) {
        long now = System.currentTimeMillis();
        // Lazily initialize start time on first record
        if (startMillis.get() == 0) {
            startMillis.compareAndSet(0, now);
        }
        samples.incrementAndGet();
        if (success) successSamples.incrementAndGet();
        totalLatencyMillis.addAndGet(Math.max(0, latencyMillis));
        if (latencyMillis >= 0) {
            latencySamples.add(latencyMillis);
        }
    }

    public Snapshot snapshot() {
        long now = System.currentTimeMillis();
        long first = startMillis.get();
        long elapsedMs = first == 0 ? 0 : Math.max(1, now - first);
        long n = samples.get();
        long ok = successSamples.get();
        long totalLat = totalLatencyMillis.get();
        if (n == 0 || elapsedMs == 0) {
            return new Snapshot(0, 0, 0d, 0d, 0, 0, 0, 0);
        }
        double avgLatency = (double) totalLat / n;
        double throughput = (n * 1000.0) / elapsedMs;
        long p95 = percentile(latencySamples, 95);
        long p99 = percentile(latencySamples, 99);
        return new Snapshot(n, ok, avgLatency, throughput, elapsedMs, first, p95, p99);
    }

    private long percentile(List<Long> vals, int pct) {
        if (vals.isEmpty()) return 0L;
        List<Long> copy;
        synchronized (vals) {
            copy = new ArrayList<>(vals);
        }
        if (copy.isEmpty()) return 0L;
        copy.sort(Long::compareTo);
        int idx = (int) Math.ceil(copy.size() * (pct / 100.0)) - 1;
        idx = Math.max(0, Math.min(idx, copy.size() - 1));
        return copy.get(idx);
    }

    public record Snapshot(long samples,
                           long successSamples,
                           double avgLatencyMs,
                           double throughputPerSec,
                           long windowMillis,
                           long firstOpAtMillis,
                           long p95LatencyMs,
                           long p99LatencyMs) { }
}
