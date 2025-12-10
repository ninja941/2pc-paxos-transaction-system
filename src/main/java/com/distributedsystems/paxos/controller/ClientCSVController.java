package com.distributedsystems.paxos.controller;

import com.distributedsystems.paxos.csvStimulatorService.CSVScenarioClientRunner;
import com.distributedsystems.paxos.service.PerformanceTracker;
import org.springframework.context.annotation.Profile;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api")
@Profile("client")
public class ClientCSVController {
    private final CSVScenarioClientRunner runner;
    private final PerformanceTracker perf;

    public ClientCSVController(CSVScenarioClientRunner runner,
                               PerformanceTracker perf) {
        this.runner = runner;
        this.perf = perf;
    }

    @PostMapping(value = "/run-csv", consumes = MediaType.TEXT_PLAIN_VALUE)
    public String runCsv(@RequestBody String csvPath,
                         @RequestParam(defaultValue = "10") int clients) {
        return runner.run(csvPath, clients);
    }

    /**
     * Client-side performance endpoint: reports throughput/latency measured
     * from when the client issues a request to when it receives a reply.
     */
    @GetMapping("/performance")
    public java.util.Map<String, Object> performance() {
        PerformanceTracker.Snapshot s = perf.snapshot();
        return java.util.Map.of(
                "avgLatencyMs", s.avgLatencyMs(),
                "throughputPerSec", s.throughputPerSec()
        );
    }
}
