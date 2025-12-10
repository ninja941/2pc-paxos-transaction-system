package com.distributedsystems.paxos.benchmark;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Thread-safe aggregator for benchmark results.
 */
public class BenchmarkStats {
    private final AtomicLong totalOps = new AtomicLong();
    private final AtomicLong successOps = new AtomicLong();
    private final AtomicLong failOps = new AtomicLong();
    private final AtomicLong readOps = new AtomicLong();
    private final AtomicLong writeOps = new AtomicLong();
    private final AtomicLong crossShardOps = new AtomicLong();
    private final List<Long> latencies = Collections.synchronizedList(new ArrayList<>());

    public void record(long latencyMillis, boolean success) {
        record(latencyMillis, success, false, false);
    }

    public void record(long latencyMillis, boolean success, boolean isRead, boolean isCrossShard) {
        totalOps.incrementAndGet();
        if (isRead) {
            readOps.incrementAndGet();
        } else {
            writeOps.incrementAndGet();
            if (isCrossShard) {
                crossShardOps.incrementAndGet();
            }
        }
        if (success) successOps.incrementAndGet();
        else failOps.incrementAndGet();
        latencies.add(latencyMillis);
    }

    public void merge(BenchmarkStats other) {
        this.totalOps.addAndGet(other.totalOps.get());
        this.successOps.addAndGet(other.successOps.get());
        this.failOps.addAndGet(other.failOps.get());
        this.readOps.addAndGet(other.readOps.get());
        this.writeOps.addAndGet(other.writeOps.get());
        this.crossShardOps.addAndGet(other.crossShardOps.get());
        synchronized (other.latencies) {
            this.latencies.addAll(other.latencies);
        }
    }

    public long getTotalOps() { return totalOps.get(); }
    public long getSuccessOps() { return successOps.get(); }
    public long getFailOps() { return failOps.get(); }
    public long getReadOps() { return readOps.get(); }
    public long getWriteOps() { return writeOps.get(); }
    public long getCrossShardOps() { return crossShardOps.get(); }

    public double avgLatency() {
        synchronized (latencies) {
            if (latencies.isEmpty()) return 0;
            long sum = 0;
            for (Long l : latencies) sum += l;
            return sum / (double) latencies.size();
        }
    }

    public long p95Latency() {
        synchronized (latencies) {
            if (latencies.isEmpty()) return 0;
            List<Long> copy = new ArrayList<>(latencies);
            Collections.sort(copy);
            int idx = (int) Math.ceil(copy.size() * 0.95) - 1;
            idx = Math.max(0, Math.min(idx, copy.size() - 1));
            return copy.get(idx);
        }
    }

    public long p99Latency() {
        synchronized (latencies) {
            if (latencies.isEmpty()) return 0;
            List<Long> copy = new ArrayList<>(latencies);
            Collections.sort(copy);
            int idx = (int) Math.ceil(copy.size() * 0.99) - 1;
            idx = Math.max(0, Math.min(idx, copy.size() - 1));
            return copy.get(idx);
        }
    }

    public String summary(long durationMillis) {
        double throughput = durationMillis == 0 ? 0 : (totalOps.get() * 1000.0 / durationMillis);
        return """
                -----------------------------
                TPC-C Style Benchmark Report
                -----------------------------
                Total Ops: %d (Reads: %d, Writes: %d, Cross-shard: %d)
                Success: %d  Fail: %d
                Avg Latency (ms): %.2f
                P95 Latency (ms): %d
                P99 Latency (ms): %d
                Throughput (ops/s): %.2f
                -----------------------------
                """.formatted(
                getTotalOps(), getReadOps(), getWriteOps(), getCrossShardOps(),
                getSuccessOps(), getFailOps(),
                avgLatency(), p95Latency(), p99Latency(), throughput);
    }
}
