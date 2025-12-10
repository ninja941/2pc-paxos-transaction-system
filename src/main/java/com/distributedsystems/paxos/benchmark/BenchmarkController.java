package com.distributedsystems.paxos.benchmark;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/benchmark")
@Profile("client")
public class BenchmarkController {

    @Autowired
    private BenchmarkRunner runner;

    @PostMapping(value = "/run", consumes = MediaType.APPLICATION_FORM_URLENCODED_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public BenchmarkSummary run(
            @RequestParam(name = "clients") int numClients,
            @RequestParam(name = "opsPerClient", required = false, defaultValue = "0") int opsPerClient,
            @RequestParam(name = "totalOps", required = false, defaultValue = "0") int totalOps,
            @RequestParam(name = "numAccounts") int numAccounts,
            @RequestParam(name = "readWritePct", required = false) Integer readWritePct,
            @RequestParam(name = "readOnlyPct", defaultValue = "0") int readOnlyPct,
            @RequestParam(name = "crossShardPct", defaultValue = "0") int crossShardPct,
            @RequestParam(name = "skew", defaultValue = "0") double skew) {

        // Allow specifying either readOnlyPct or readWritePct (mutually overriding)
        if (readWritePct != null) {
            int rw = Math.max(0, Math.min(100, readWritePct));
            readOnlyPct = 100 - rw;
        }

        // If caller provides totalOps, derive opsPerClient to match total
        if (totalOps > 0) {
            opsPerClient = (int)Math.ceil(totalOps / (double)numClients);
        }

        if (opsPerClient <= 0) {
            throw new IllegalArgumentException("opsPerClient must be > 0 (or specify totalOps)");
        }

        return runner.run(numClients, opsPerClient, numAccounts, readOnlyPct, crossShardPct, skew);
    }
}
