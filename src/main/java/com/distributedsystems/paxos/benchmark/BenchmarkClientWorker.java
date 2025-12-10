package com.distributedsystems.paxos.benchmark;

import com.distributedsystems.paxos.apiGateway.dto.BalanceResponse;
import com.distributedsystems.paxos.apiGateway.dto.ClientTransactionResponse;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.client.RestTemplate;

import java.util.Random;

/**
 * Executes a SmallBank-like workload mix for a single client.
 */
public class BenchmarkClientWorker implements Runnable {
    private final int numAccounts;
    private final int ops;
    private final BenchmarkStats stats = new BenchmarkStats();
    private final Random rnd = new Random();
    private final String clientId;
    private final double readOnlyPercent;
    private final double crossShardPercent;
    private final double skew;
    private final RestTemplate restTemplate = new RestTemplate();

    public BenchmarkClientWorker(com.distributedsystems.paxos.apiGateway.ClientRouter router,
                                 int numAccounts,
                                 int ops,
                                 String clientId,
                                 @Value("${paxos.benchmark.readOnlyPercent:0.3}") double readOnlyPercent,
                                 @Value("${paxos.benchmark.crossShardPercent:0.4}") double crossShardPercent,
                                 @Value("${paxos.benchmark.skew:0.0}") double skew) {
        this.numAccounts = numAccounts;
        this.ops = ops;
        this.clientId = clientId;
        this.readOnlyPercent = readOnlyPercent;
        this.crossShardPercent = crossShardPercent;
        this.skew = skew;
    }

    public BenchmarkStats getStats() { return stats; }

    @Override
    public void run() {
        double roPct = readOnlyPercent * 100.0;
        double csPct = crossShardPercent * 100.0;
        for (int i = 0; i < ops; i++) {
            int from = pickAccount(numAccounts, skew);
            int to;

            boolean isCrossShard = rnd.nextDouble() * 100.0 < csPct;
            if (isCrossShard) {
                do {
                    to = pickAccount(numAccounts, skew);
                } while (to == from || (to % 3) == (from % 3));
            } else {
                do {
                    to = pickAccount(numAccounts, skew);
                } while (to == from || (to % 3) != (from % 3));
            }

            boolean readOnly = rnd.nextDouble() * 100.0 < roPct;
            long ts = System.nanoTime();
            if (readOnly) {
                com.distributedsystems.paxos.apiGateway.dto.BalanceRequest br =
                        new com.distributedsystems.paxos.apiGateway.dto.BalanceRequest(String.valueOf(from), clientId, ts);
                BalanceResponse resp;
                try {
                    resp = restTemplate.postForObject(shardUrl(from) + "/api/client/balance", br, BalanceResponse.class);
                } catch (Exception e) {
                    resp = BalanceResponse.fail(null, e.toString());
                }
                long latency = (System.nanoTime() - ts) / 1_000_000;
                stats.record(latency, resp.isSuccess(), true, false);
            } else {
                long amt = rnd.nextInt(50) + 1;
                com.distributedsystems.paxos.apiGateway.dto.ClientTransactionRequest txRequest =
                        new com.distributedsystems.paxos.apiGateway.dto.ClientTransactionRequest(
                                String.valueOf(from), String.valueOf(to), amt);
                txRequest.setClientId(clientId);
                txRequest.setClientTsMillis(ts);
                String url = shardUrl(from) + "/api/client/submit";
                boolean ok = false;
                try {
                    ClientTransactionResponse resp = restTemplate.postForObject(url, txRequest, ClientTransactionResponse.class);
                    ok = resp != null && resp.issuccess();
                } catch (Exception ignored) {
                    ok = false;
                }
                long latency = (System.nanoTime() - ts) / 1_000_000;
                stats.record(latency, ok, false, isCrossShard);
            }
        }
    }

    private int pickAccount(int numAccounts, double skew) {
        if (skew <= 0) {
            return rnd.nextInt(numAccounts) + 1; // uniform
        }
        int hotspotSize = Math.max(1, (int) (numAccounts * 0.10));
        double r = rnd.nextDouble();
        if (r < skew) {
            return rnd.nextInt(hotspotSize) + 1; // hotspot
        }
        return rnd.nextInt(numAccounts) + 1;
    }

    private String shardUrl(int acc) {
        int mod = acc % 3;
        return switch (mod) {
            case 1 -> "http://localhost:8081";
            case 2 -> "http://localhost:8082";
            case 0 -> "http://localhost:8083";
            default -> throw new IllegalStateException("unexpected shard mod");
        };
    }
}
