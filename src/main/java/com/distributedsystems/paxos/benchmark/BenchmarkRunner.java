package com.distributedsystems.paxos.benchmark;

import com.distributedsystems.paxos.service.PerformanceTracker;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestTemplate;

import java.util.ArrayList;
import java.util.List;
import java.util.Scanner;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;
import org.springframework.web.client.RestClientResponseException;

@Component
public class BenchmarkRunner {
    private static final Logger log = LoggerFactory.getLogger(BenchmarkRunner.class);

    private final RestTemplate restTemplate = new RestTemplate();
    private final PerformanceTracker perf;

    public BenchmarkRunner(PerformanceTracker perf) {
        this.perf = perf;
    }

    public BenchmarkSummary run(int numClients, int opsPerClient, int numAccounts,
                                int readOnlyPct,
                                int crossShardPct,
                                double skew) {
        // Use full keyspace up to 9000 to hit all shards
        int maxAccounts = Math.min(9000, Math.max(numAccounts, 1));
        double ro = Math.max(0, readOnlyPct) / 100.0;
        double cs = Math.max(0, crossShardPct) / 100.0;
        double sk = Math.max(0, skew);

        // Reset balances immediately on arrival
        int initThreads = Math.min(maxAccounts, 16);
        ExecutorService initExec = new java.util.concurrent.ThreadPoolExecutor(
                Math.max(initThreads, 16),
                Math.max(64, initThreads * 2),
                60L, java.util.concurrent.TimeUnit.SECONDS,
                new java.util.concurrent.LinkedBlockingQueue<>(),
                new java.util.concurrent.ThreadPoolExecutor.CallerRunsPolicy());
        IntStream.rangeClosed(1, maxAccounts).forEach(id -> initExec.submit(() -> resetAccountWithRetry(id, 100)));
        initExec.shutdown();
        while (!initExec.isTerminated()) {
            try { Thread.sleep(10); } catch (InterruptedException ignored) { Thread.currentThread().interrupt(); }
        }

        log.info("Benchmark params -> clients={}, opsPerClient={}, numAccounts={}, readOnlyPct={} crossShardPct={} skew={}",
                numClients, opsPerClient, maxAccounts, readOnlyPct, crossShardPct, skew);
        System.out.println("Press ENTER to start benchmark...");
        new Scanner(System.in).nextLine();

        // Execute benchmark using PUBLIC CLIENT API (8090)
        String clientUrl = "http://localhost:8090/api/client/submit";
        ExecutorService exec = new java.util.concurrent.ThreadPoolExecutor(
                Math.max(numClients, 32),
                Math.max(128, numClients * 2),
                60L, java.util.concurrent.TimeUnit.SECONDS,
                new java.util.concurrent.LinkedBlockingQueue<>(),
                new java.util.concurrent.ThreadPoolExecutor.CallerRunsPolicy());
        AtomicLong totalOps = new AtomicLong();
        AtomicLong success = new AtomicLong();
        List<Long> latencies = java.util.Collections.synchronizedList(new ArrayList<>());

        long start = System.currentTimeMillis();
        List<Future<?>> futures = new ArrayList<>();
        for (int i = 0; i < numClients; i++) {
            for (int j = 0; j < opsPerClient; j++) {
                futures.add(exec.submit(() -> {
                    var rnd = java.util.concurrent.ThreadLocalRandom.current();
                    int from = pickAccount(maxAccounts, sk, rnd);
                    boolean isRead = rnd.nextDouble() < ro;

                    int to = from;
                    boolean cross = false;
                    if (!isRead) {
                        cross = rnd.nextDouble() < cs; // cross-shard percentage applies to write ops only
                        if (cross) {
                            do { to = pickAccount(maxAccounts, sk, rnd); } while (to == from || shardOf(to) == shardOf(from));
                        } else {
                            do { to = pickAccount(maxAccounts, sk, rnd); } while (to == from || shardOf(to) != shardOf(from));
                        }
                    }
                    long ts = System.nanoTime();
                    boolean ok = false;
                    boolean replied = false;
                    try {
                        if (isRead) {
                            var br = new com.distributedsystems.paxos.apiGateway.dto.BalanceRequest(String.valueOf(from), "bench", ts);
                            restTemplate.postForEntity("http://localhost:8090/api/client/balance", br, String.class);
                            replied = true;
                            ok = true;
                        } else {
                            Tx dto = new Tx(from, to, rnd.nextInt(50) + 1);
                            restTemplate.postForEntity(clientUrl, dto, String.class);
                            replied = true;
                            ok = true;
                        }
                    } catch (RestClientResponseException e) {
                        replied = true; // HTTP response received but not 2xx
                        ok = false;
                    } catch (Exception e) {
                        ok = false;
                    }
                    long latency = (System.nanoTime() - ts) / 1_000_000;
                    if (replied) {
                        latencies.add(latency);
                        totalOps.incrementAndGet();
                        if (ok) success.incrementAndGet();
                        perf.record(latency, ok);
                    }
                }));
            }
        }
        for (Future<?> f : futures) {
            try { f.get(); } catch (Exception e) { log.warn("Benchmark worker error: {}", e.toString()); }
        }
        exec.shutdown();
        try { exec.awaitTermination(5, TimeUnit.SECONDS); } catch (InterruptedException ignored) { Thread.currentThread().interrupt(); }

        long duration = System.currentTimeMillis() - start;
        BenchmarkStats agg = new BenchmarkStats();
        for (Long l : latencies) agg.record(l, true);
        agg.merge(new BenchmarkStats()); // no-op just reuse summary
        BenchmarkSummary summary = new BenchmarkSummary();
        summary.numClients = numClients;
        summary.opsPerClient = opsPerClient;
        summary.numAccounts = numAccounts;
        summary.totalOps = totalOps.get();
        double throughput = duration == 0 ? 0 : (totalOps.get() * 1000.0 / duration);
        summary.throughputOpsPerSec = throughput;
        summary.avgLatencyMs = avg(latencies);
        summary.p95LatencyMs = percentile(latencies, 95);
        summary.p99LatencyMs = percentile(latencies, 99);
        log.info("""
                === Benchmark Summary ===
                Ops=%d Success=%d Fail=%d DurationMs=%d Throughput=%.2f ops/s
                Avg=%.2fms P95=%.0fms P99=%.0fms
                """.formatted(
                totalOps.get(), success.get(), totalOps.get() - success.get(), duration, throughput,
                summary.avgLatencyMs, summary.p95LatencyMs, summary.p99LatencyMs));
        return summary;
    }

    // backward compatibility for callers not providing overrides
    public BenchmarkSummary run(int numClients, int opsPerClient, int numAccounts) {
        return run(numClients, opsPerClient, numAccounts, 0, 0, 0);
    }

    private int pickAccount(int numAccounts, double skew, java.util.concurrent.ThreadLocalRandom rnd) {
        if (skew <= 0) {
            return rnd.nextInt(numAccounts) + 1; // uniform
        }
        int hotspotSize = Math.max(1, (int) (numAccounts * 0.10));
        double r = rnd.nextDouble();
        if (r < skew) {
            return rnd.nextInt(hotspotSize) + 1; // hotspot accounts
        }
        return rnd.nextInt(numAccounts) + 1;
    }

    private int shardOf(int acct) {
        if (acct <= 3000) return 1;
        if (acct <= 6000) return 2;
        return 3;
    }

    private void resetAccountWithRetry(int account, int balance) {
        String proxyUrl = "http://localhost:8090/api/client/resetBalance?account=" + account + "&balance=" + balance;
        String shardUrl = shardBase(account) + "/api/client/resetBalance?account=" + account + "&balance=" + balance;
        int attempts = 0;
        while (attempts < 3) {
            attempts++;
            try {
                restTemplate.postForObject(proxyUrl, null, String.class);
                return;
            } catch (Exception e) {
                try {
                    restTemplate.postForObject(shardUrl, null, String.class);
                    return;
                } catch (Exception ignored) { }
                try { Thread.sleep(10); } catch (InterruptedException ie) { Thread.currentThread().interrupt(); return; }
            }
        }
        log.warn("init account {} failed after retries", account);
    }

    private String shardBase(long account) {
        if (account <= 3000) return "http://localhost:8081";
        if (account <= 6000) return "http://localhost:8084";
        return "http://localhost:8087";
    }

    private double avg(List<Long> vals) {
        if (vals.isEmpty()) return 0;
        long sum = 0;
        for (Long v : vals) sum += v;
        return sum / (double) vals.size();
    }

    private long percentile(List<Long> vals, int pct) {
        if (vals.isEmpty()) return 0;
        List<Long> copy;
        synchronized (vals) {
            copy = new ArrayList<>(vals);
        }
        copy.sort(Long::compareTo);
        int idx = (int) Math.ceil(copy.size() * (pct / 100.0)) - 1;
        idx = Math.max(0, Math.min(idx, copy.size() - 1));
        return copy.get(idx);
    }

    private static class Tx {
        public long fromAccount;
        public long toAccount;
        public long amount;
        Tx(long f, long t, long a) { this.fromAccount = f; this.toAccount = t; this.amount = a; }
    }
}
