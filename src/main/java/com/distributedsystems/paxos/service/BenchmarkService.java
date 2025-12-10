package com.distributedsystems.paxos.service;

import com.distributedsystems.paxos.apiGateway.ClientRouter;
import com.distributedsystems.paxos.apiGateway.dto.BalanceResponse;
import com.distributedsystems.paxos.apiGateway.dto.ClientTransactionResponse;
import com.distributedsystems.paxos.service.ShardResolver;
import com.distributedsystems.paxos.service.PerformanceTracker;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Simple benchmark runner that issues a configurable mix of balance (read-only)
 * and transfer (read-write) operations with optional skewed key access.
 */
@Service
@org.springframework.context.annotation.Profile("!client")
public class BenchmarkService {
    private static final Logger log = LoggerFactory.getLogger(BenchmarkService.class);
    private static final int DATASET_SIZE = 9000;
    private static final int SHARD_SIZE = 3000;
    private static final int MAX_WAIT_SECONDS = 180;

    private final ClientRouter clientRouter;
    private final ShardResolver shardResolver;
    private final PerformanceTracker perf;

    public BenchmarkService(ClientRouter clientRouter,
                            ShardResolver shardResolver,
                            PerformanceTracker perf) {
        this.clientRouter = clientRouter;
        this.shardResolver = shardResolver;
        this.perf = perf;
    }

    public record BenchmarkConfig(double readOnlyFraction,
                                  double crossShardFraction,
                                  double skew,
                                  int operations) { }

    public String runBenchmark(BenchmarkConfig cfg) {
        BenchmarkConfig normalized = normalize(cfg);
        log.info("Benchmark starting: {}", normalized);
        perf.reset();

        int ops = normalized.operations();
        int concurrency = Math.min(32, Math.max(1, ops / 25 + 1));
        ExecutorService pool = new java.util.concurrent.ThreadPoolExecutor(
                Math.max(concurrency, 32),
                Math.max(128, concurrency * 2),
                60L, TimeUnit.SECONDS,
                new java.util.concurrent.LinkedBlockingQueue<>(10000));
        List<Future<?>> futures = new ArrayList<>(ops);
        AtomicLong ok = new AtomicLong();
        AtomicLong fail = new AtomicLong();
        AtomicLong reads = new AtomicLong();
        AtomicLong writes = new AtomicLong();
        AtomicLong cross = new AtomicLong();

        KeySampler sampler = new KeySampler(normalized.skew());
        long start = System.currentTimeMillis();

        for (int i = 0; i < ops; i++) {
            futures.add(pool.submit(() -> {
                var rnd = ThreadLocalRandom.current();
                try {
                    if (rnd.nextDouble() < normalized.readOnlyFraction()) {
                        reads.incrementAndGet();
                        long id = sampler.nextAccount(rnd);
                        BalanceResponse r = clientRouter.balanceWithRetry(String.valueOf(id), 3);
                        if (r.isSuccess()) ok.incrementAndGet();
                        else fail.incrementAndGet();
                        return;
                    }
                    writes.incrementAndGet();
                    boolean doCrossShard = rnd.nextDouble() < normalized.crossShardFraction();
                    if (doCrossShard) cross.incrementAndGet();
                    AccountPair pair = pickPair(sampler, rnd, doCrossShard);
                    long amount = 1 + rnd.nextInt(10);
                    ClientTransactionResponse resp = clientRouter.submitWithRetry(
                            String.valueOf(pair.from()),
                            String.valueOf(pair.to()),
                            amount,
                            "bench-" + UUID.randomUUID(),
                            System.currentTimeMillis(),
                            3);
                    if (resp.issuccess()) ok.incrementAndGet();
                    else fail.incrementAndGet();
                } catch (Exception e) {
                    fail.incrementAndGet();
                    log.warn("Benchmark task error: {}", e.toString());
                }
            }));
        }

        waitForAll(futures);
        pool.shutdown();
        try { pool.awaitTermination(5, TimeUnit.SECONDS); } catch (InterruptedException ignored) { Thread.currentThread().interrupt(); }

        long elapsed = Math.max(1, System.currentTimeMillis() - start);
        PerformanceTracker.Snapshot snap = perf.snapshot();
        String summary = String.format(
                "benchmark ops=%d ok=%d fail=%d reads=%d writes=%d crossWrites=%d durationMs=%d throughput=%.2f/s avgLatencyMs=%.2f skew=%.2f readOnlyFraction=%.2f crossShardFraction=%.2f concurrency=%d",
                ops, ok.get(), fail.get(), reads.get(), writes.get(), cross.get(),
                elapsed, snap.throughputPerSec(), snap.avgLatencyMs(),
                normalized.skew(), normalized.readOnlyFraction(), normalized.crossShardFraction(),
                concurrency);
        log.info("Benchmark done: {}", summary);
        return summary;
    }

    private void waitForAll(List<Future<?>> futures) {
        for (Future<?> f : futures) {
            try {
                f.get(MAX_WAIT_SECONDS, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (ExecutionException | TimeoutException e) {
                log.warn("Benchmark worker failed: {}", e.toString());
            }
        }
        futures.clear();
    }

    private AccountPair pickPair(KeySampler sampler, ThreadLocalRandom rnd, boolean crossShard) {
        long from = sampler.nextAccount(rnd);
        ShardResolver.Shard fromShard = shardResolver.shardForAccount(String.valueOf(from));
        if (fromShard == null) fromShard = ShardResolver.Shard.C1;

        for (int attempt = 0; attempt < 6; attempt++) {
            long candidate = sampler.nextAccount(rnd);
            ShardResolver.Shard candShard = shardResolver.shardForAccount(String.valueOf(candidate));
            if (candShard == null) candShard = fromShard;
            if (crossShard && candShard != fromShard) {
                return new AccountPair(from, candidate);
            }
            if (!crossShard && candShard == fromShard && candidate != from) {
                return new AccountPair(from, candidate);
            }
        }
        // Fallback if we could not satisfy the constraint in the sampling loop.
        if (crossShard) {
            ShardResolver.Shard target = pickDifferentShard(fromShard, rnd);
            return new AccountPair(from, randomAccountInShard(target, rnd));
        } else {
            return new AccountPair(from, randomAccountInShard(fromShard, rnd));
        }
    }

    private ShardResolver.Shard pickDifferentShard(ShardResolver.Shard shard, ThreadLocalRandom rnd) {
        return switch (shard) {
            case C1 -> rnd.nextBoolean() ? ShardResolver.Shard.C2 : ShardResolver.Shard.C3;
            case C2 -> rnd.nextBoolean() ? ShardResolver.Shard.C1 : ShardResolver.Shard.C3;
            case C3 -> rnd.nextBoolean() ? ShardResolver.Shard.C1 : ShardResolver.Shard.C2;
        };
    }

    private long randomAccountInShard(ShardResolver.Shard shard, ThreadLocalRandom rnd) {
        return switch (shard) {
            case C1 -> 1 + rnd.nextInt(SHARD_SIZE);
            case C2 -> 3001 + rnd.nextInt(SHARD_SIZE);
            case C3 -> 6001 + rnd.nextInt(SHARD_SIZE);
        };
    }

    private BenchmarkConfig normalize(BenchmarkConfig cfg) {
        if (cfg == null) {
            return new BenchmarkConfig(0.5, 0.5, 0.0, 100);
        }
        double reads = clamp01(cfg.readOnlyFraction());
        double cross = clamp01(cfg.crossShardFraction());
        double skew = clamp01(cfg.skew());
        int ops = cfg.operations() <= 0 ? 100 : cfg.operations();
        return new BenchmarkConfig(reads, cross, skew, ops);
    }

    private double clamp01(double v) {
        if (Double.isNaN(v) || Double.isInfinite(v)) return 0.0;
        return Math.max(0.0, Math.min(1.0, v));
    }

    private record AccountPair(long from, long to) {}

    /**
     * Draws account ids with optional Zipf-like skew (skew=0 => uniform, skew=1 => heavy head).
     */
    private static class KeySampler {
        private final double[] cdf; // null => uniform

        KeySampler(double skew) {
            skew = Math.max(0.0, Math.min(1.0, skew));
            if (skew <= 1e-9) {
                this.cdf = null;
            } else {
                double exponent = 1.0 + (4.0 * skew); // wider spread for higher skew
                this.cdf = new double[DATASET_SIZE];
                double sum = 0.0;
                for (int i = 1; i <= DATASET_SIZE; i++) {
                    sum += 1.0 / Math.pow(i, exponent);
                    cdf[i - 1] = sum;
                }
                for (int i = 0; i < cdf.length; i++) {
                    cdf[i] = cdf[i] / sum;
                }
            }
        }

        long nextAccount(ThreadLocalRandom rnd) {
            if (cdf == null) {
                return 1 + rnd.nextInt(DATASET_SIZE);
            }
            double u = rnd.nextDouble();
            int idx = Arrays.binarySearch(cdf, u);
            if (idx < 0) idx = -idx - 1;
            if (idx < 0) idx = 0;
            if (idx >= DATASET_SIZE) idx = DATASET_SIZE - 1;
            return 1L + idx;
        }
    }
}
