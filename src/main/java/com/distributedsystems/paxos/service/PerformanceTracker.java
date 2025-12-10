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
    private final AtomicLong firstReplyMillis = new AtomicLong(0);
    private final AtomicLong lastReplyMillis = new AtomicLong(0);
    private final AtomicLong completedCount = new AtomicLong();
    private final AtomicLong successCount = new AtomicLong();
    private final AtomicLong totalLatencyMillis = new AtomicLong();
    private final List<Long> latencySamples = Collections.synchronizedList(new ArrayList<>());

    public void reset() {
        firstReplyMillis.set(0);
        lastReplyMillis.set(0);
        completedCount.set(0);
        successCount.set(0);
        totalLatencyMillis.set(0);
        synchronized (latencySamples) {
            latencySamples.clear();
        }
    }

    public void record(long latencyMillis, boolean success) {
        if (latencyMillis < 0) {
            // Ignore drops/timeouts that never received a reply.
            return;
        }
        long now = System.currentTimeMillis();
        // Lazily initialize start time on first reply
        if (firstReplyMillis.get() == 0) {
            firstReplyMillis.compareAndSet(0, now);
        }
        lastReplyMillis.set(now);
        completedCount.incrementAndGet();
        if (success) successCount.incrementAndGet();
        long safeLatency = Math.max(0, latencyMillis);
        totalLatencyMillis.addAndGet(safeLatency);
        latencySamples.add(safeLatency);
    }

    public Snapshot snapshot() {
        long first = firstReplyMillis.get();
        long last = lastReplyMillis.get();
        long n = completedCount.get();
        long ok = successCount.get();
        long totalLat = totalLatencyMillis.get();
        long fail = Math.max(0, n - ok);
        if (n == 0 || first == 0 || last == 0) {
            return new Snapshot(0, 0, 0, 0d, 0d, 0, 0, 0, 0, 0);
        }
        long windowMillis = Math.max(0, last - first);
        double avgLatency = n == 0 ? 0d : (double) totalLat / n;
        double throughput = windowMillis > 0 ? (n * 1000.0) / windowMillis : 0d;
        long p95 = percentile(latencySamples, 95);
        long p99 = percentile(latencySamples, 99);
        return new Snapshot(n, ok, fail, avgLatency, throughput, windowMillis, first, last, p95, p99);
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

    public record Snapshot(long completedCount,
                           long successCount,
                           long failedCount,
                           double avgLatencyMs,
                           double throughputPerSec,
                           long windowMillis,
                           long firstOpAtMillis,
                           long lastOpAtMillis,
                           long p95LatencyMs,
                           long p99LatencyMs) { }
}
