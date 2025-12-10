package com.distributedsystems.paxos.controller;

import com.distributedsystems.paxos.apiGateway.dto.ClientTransactionRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.client.RestTemplate;

/**
 * Exposes public client endpoints when running in the standalone client profile.
 * Forwards requests to the appropriate shard leader HTTP endpoint.
 */
@RestController
@RequestMapping("/api/client")
@Profile("client")
public class ClientBenchmarkProxyController {
    private static final Logger log = LoggerFactory.getLogger(ClientBenchmarkProxyController.class);
    private final RestTemplate restTemplate = new RestTemplate();

    /** DTO used by the benchmark runner. */
    public record BenchmarkTx(long fromAccount, long toAccount, long amount) {}

    @PostMapping("/submit")
    public ResponseEntity<String> submit(@RequestBody BenchmarkTx tx) {
        String target = shardBase(tx.fromAccount());
        ClientTransactionRequest req = new ClientTransactionRequest(
                String.valueOf(tx.fromAccount()),
                String.valueOf(tx.toAccount()),
                tx.amount());
        try {
            restTemplate.postForEntity(target + "/api/client/submit", req, String.class);
            return ResponseEntity.ok("ok");
        } catch (Exception e) {
            log.warn("Forward submit failed: {}", e.toString());
            return ResponseEntity.status(502).body("forward failed");
        }
    }

    @PostMapping("/resetBalance")
    public ResponseEntity<String> reset(@RequestParam("account") long account,
                                        @RequestParam("balance") long balance) {
        String target = shardBase(account);
        try {
            restTemplate.postForEntity(
                    target + "/api/client/resetBalance?account=" + account + "&balance=" + balance,
                    null, String.class);
            return ResponseEntity.ok("ok");
        } catch (Exception e) {
            log.warn("Forward resetBalance failed: {}", e.toString());
            return ResponseEntity.status(502).body("forward failed");
        }
    }

    private String shardBase(long account) {
        if (account <= 3000) return "http://localhost:8081";
        if (account <= 6000) return "http://localhost:8084";
        return "http://localhost:8087";
    }
}
