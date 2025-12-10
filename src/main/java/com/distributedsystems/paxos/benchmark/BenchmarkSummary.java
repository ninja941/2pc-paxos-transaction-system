package com.distributedsystems.paxos.benchmark;

public class BenchmarkSummary {
    public int numClients;
    public int opsPerClient;
    public int numAccounts;
    public long totalOps;
    public double throughputOpsPerSec;
    public double avgLatencyMs;
    public double p95LatencyMs;
    public double p99LatencyMs;

    public BenchmarkSummary() {}
}
