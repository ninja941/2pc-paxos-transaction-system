/*
 * Decompiled with CFR 0.152.
 * 
 * Could not load the following classes:
 *  com.distributedsystems.paxos.apiGateway.dto.ClientTransactionResponse
 *  com.fasterxml.jackson.databind.ObjectMapper
 *  org.slf4j.Logger
 *  org.slf4j.LoggerFactory
 *  org.springframework.context.annotation.Profile
 *  org.springframework.http.ResponseEntity
 *  org.springframework.web.bind.annotation.PostMapping
 *  org.springframework.web.bind.annotation.RequestBody
 *  org.springframework.web.bind.annotation.RequestMapping
 *  org.springframework.web.bind.annotation.RequestParam
 *  org.springframework.web.bind.annotation.RestController
 */
package com.distributedsystems.paxos.controller;

import com.distributedsystems.paxos.apiGateway.dto.BalanceRequest;
import com.distributedsystems.paxos.apiGateway.dto.BalanceResponse;
import com.distributedsystems.paxos.apiGateway.dto.ClientTransactionRequest;
import com.distributedsystems.paxos.apiGateway.dto.ClientTransactionResponse;
import com.distributedsystems.paxos.model.CustomerAccount;
import com.distributedsystems.paxos.repository.CustomerAccountRepository;
import com.distributedsystems.paxos.service.ShardResolver;
import com.distributedsystems.paxos.service.LockManager;
import com.distributedsystems.paxos.service.phaseServiceImpl.LeaderElectionImpl;
import com.distributedsystems.paxos.state.NodeState;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping(value={"/api/client"})
@Profile(value={"!client"})
public class ClientController {
    private static final Logger log = LoggerFactory.getLogger(ClientController.class);
    private final NodeState ns;
    private final LeaderElectionImpl leader;
    private final ShardResolver shardResolver;
    private final LockManager lockManager;
    private static final Map<Integer, Integer> GRPC_TO_HTTP = Map.of(9091, 8081, 9092, 8082, 9093, 8083, 9094, 8084, 9095, 8085, 9096, 8086, 9097, 8087, 9098, 8088, 9099, 8089);
    private final ObjectMapper mapper = new ObjectMapper();
    private final CustomerAccountRepository accountRepo;

    public ClientController(NodeState ns, LeaderElectionImpl leader, ShardResolver shardResolver, LockManager lockManager, CustomerAccountRepository accountRepo) {
        this.ns = ns;
        this.leader = leader;
        this.shardResolver = shardResolver;
        this.lockManager = lockManager;
        this.accountRepo = accountRepo;
    }

    @PostMapping(value={"/createAccount"})
    public ResponseEntity<Void> createAccount(@RequestParam(value="accountId") long accountId, @RequestParam(name="initialBalance", defaultValue="100") long initialBalance) {
        String name = String.valueOf(accountId);
        CustomerAccount acc = this.accountRepo.findByName(name).orElseGet(CustomerAccount::new);
        acc.setName(name);
        acc.setBalance(initialBalance);
        this.accountRepo.save(acc);
        return ResponseEntity.ok().build();
    }

    @PostMapping(value={"/resetBalance"})
    public ResponseEntity<Void> resetBalance(@RequestParam(value="account") long accountId, @RequestParam(value="balance") long balance) {
        String name = String.valueOf(accountId);
        CustomerAccount acc = this.accountRepo.findByName(name).orElseGet(CustomerAccount::new);
        acc.setName(name);
        acc.setBalance(balance);
        this.accountRepo.save(acc);
        return ResponseEntity.ok().build();
    }

    @PostMapping(value={"/submit"}, consumes={"application/json"}, produces={"application/json"})
    public ClientTransactionResponse submit(@RequestBody ClientTransactionRequest req) {
        String self = this.ns.getSelfNodeId();
        if (req.getClientId() == null) {
            req.setClientId("cli-" + String.valueOf(UUID.randomUUID()));
        }
        if (req.getClientTsMillis() == null) {
            req.setClientTsMillis(System.nanoTime());
        }
        if (this.ns.isLeader()) {
            boolean success = false;
            try {
                success = this.leader.proposeTransaction(req.getFrom(), req.getTo(), req.getAmount(), req.getClientId(), req.getClientTsMillis() == null ? 0L : req.getClientTsMillis());
            } catch (DataIntegrityViolationException dive) {
                log.info("[{}] duplicate client op detected {} -> {} clientId={} ts={}; treating as success", self, req.getFrom(), req.getTo(), req.getClientId(), req.getClientTsMillis());
                return ClientTransactionResponse.check((String)this.ns.getLeaderId(), (Long)this.ns.getHighestBallotSeen(), null, (String)("duplicate@" + self));
            }
            if (success) {
                log.info("[{}] accepted {} -> {} amt={} client={}", self, req.getFrom(), req.getTo(), req.getAmount(), req.getClientId());
                return ClientTransactionResponse.check((String)this.ns.getLeaderId(), (Long)this.ns.getHighestBallotSeen(), null, (String)("accepted@" + self));
            }
            String reason = this.leader.getLast2pcAbortReason();
            if ("prepare_quorum_failed".equals(reason) || "prepare_timeout".equals(reason)) {
                // Coordinator could not reach quorum in prepare; let client retry.
                return ClientTransactionResponse.skip(this.ns.getLeaderId(), "prepare_no_quorum_skip");
            }
            if ("lock_busy".equals(reason)) {
                log.warn("[{}] proposal rejected lock_busy for {} -> {} clientId={}", self, req.getFrom(), req.getTo(), req.getClientId());
                return ClientTransactionResponse.skip(this.ns.getLeaderId(), "lock_busy");
            }
            String msg = reason == null || reason.isBlank() ? "proposal_failed" : reason;
            // If participant prepare failed, surface abort immediately so client stops retrying.
            if ("participant_prepare_failed".equals(reason) || "participant_prepare_timeout".equals(reason)) {
                return ClientTransactionResponse.fail(this.ns.getLeaderId(), msg);
            }
            if ("participant_cluster_record_locked".equals(reason)) {
                return ClientTransactionResponse.fail(this.ns.getLeaderId(), "participant_cluster_record_locked");
            }
            return ClientTransactionResponse.fail(this.ns.getLeaderId(), msg);
        }
        ShardResolver.Shard senderShard = this.shardResolver.shardForAccount(req.getFrom());
        String leaderId = this.ns.getLeaderId();
        if (leaderId == null || leaderId.isBlank() || this.shardResolver.shardForNode(leaderId) != senderShard) {
            leaderId = this.canonicalLeaderForShard(senderShard);
        }
        if (leaderId != null && leaderId.equals(this.ns.getSelfNodeId())) {
            boolean success;
            if (!this.ns.isLeader()) {
                this.ns.setLeaderId(this.ns.getSelfNodeId());
                this.ns.resetLeaderTraffic();
            }
            try {
                success = this.leader.proposeTransaction(req.getFrom(), req.getTo(), req.getAmount(), req.getClientId(), req.getClientTsMillis() == null ? 0L : req.getClientTsMillis());
            } catch (DataIntegrityViolationException dive) {
                log.info("[{}] duplicate client op detected {} -> {} clientId={} ts={}; treating as success", self, req.getFrom(), req.getTo(), req.getClientId(), req.getClientTsMillis());
                return ClientTransactionResponse.check((String)this.ns.getSelfNodeId(), (Long)this.ns.getHighestBallotSeen(), null, (String)"duplicate@self-fallback");
            }
            if (success) {
                return ClientTransactionResponse.check((String)this.ns.getSelfNodeId(), (Long)this.ns.getHighestBallotSeen(), null, (String)"accepted@self-fallback");
            }
            String reason = this.leader.getLast2pcAbortReason();
            if ("prepare_quorum_failed".equals(reason) || "prepare_timeout".equals(reason)) {
                return ClientTransactionResponse.skip((String)this.ns.getSelfNodeId(), "prepare_no_quorum_skip");
            }
            if ("lock_busy".equals(reason)) {
                return ClientTransactionResponse.skip((String)this.ns.getSelfNodeId(), "lock_busy");
            }
            String msg = reason == null || reason.isBlank() ? "proposal_failed" : reason;
            if ("participant_prepare_failed".equals(reason) || "participant_prepare_timeout".equals(reason)) {
                return ClientTransactionResponse.fail((String)this.ns.getSelfNodeId(), msg);
            }
            if ("participant_cluster_record_locked".equals(reason)) {
                return ClientTransactionResponse.fail((String)this.ns.getSelfNodeId(), "participant_cluster_record_locked");
            }
            return ClientTransactionResponse.fail((String)this.ns.getSelfNodeId(), msg);
        }
        if (!this.ns.isSelfLive()) {
            log.warn("[{}] submit: self not live in current set; rejecting", (Object)self);
            return ClientTransactionResponse.fail((String)leaderId, (String)("self not live@" + self));
        }
        try {
            int leaderGrpcPort = Integer.parseInt(leaderId.split(":")[1]);
            int leaderHttpPort = GRPC_TO_HTTP.getOrDefault(leaderGrpcPort, 8081);
            URL url = new URL("http://localhost:" + leaderHttpPort + "/api/client/submit");
            HttpURLConnection conn = (HttpURLConnection)url.openConnection();
            conn.setConnectTimeout(2000);
            conn.setReadTimeout(12000);
            conn.setRequestMethod("POST");
            conn.setDoOutput(true);
            conn.setRequestProperty("Content-Type", "application/json");
            byte[] body = this.mapper.writeValueAsBytes((Object)req);
            try (OutputStream os = conn.getOutputStream();){
                os.write(body);
            }
            int code = conn.getResponseCode();
            InputStream is = code >= 200 && code < 300 ? conn.getInputStream() : conn.getErrorStream();
            String resp = ClientController.readAll(is);
            conn.disconnect();
            ClientTransactionResponse reply = (ClientTransactionResponse)this.mapper.readValue(resp, ClientTransactionResponse.class);
            if (reply.getLeaderId() == null || reply.getLeaderId().isBlank()) {
                reply.setLeaderId(leaderId);
            }
            return reply;
        }
        catch (Exception e) {
            log.error("[{}] forward-to-leader {} failed: {}", new Object[]{self, leaderId, e.toString()});
            return ClientTransactionResponse.fail((String)leaderId, (String)("forward failed@" + self + ": " + e.getMessage()));
        }
    }

    @PostMapping(value={"/balance"}, consumes={"application/json"}, produces={"application/json"})
    public BalanceResponse balance(@RequestBody BalanceRequest req) {
        String self = this.ns.getSelfNodeId();
        if (req.getAccountId() == null || req.getAccountId().isBlank()) {
            return BalanceResponse.fail(this.ns.getLeaderId(), "accountId required@" + self);
        }
        if (this.ns.isLeader()) {
            if (isLocked(req.getAccountId())) {
                return BalanceResponse.fail(this.ns.getLeaderId(), "lock_busy");
            }
            long bal = this.accountRepo.findByName(req.getAccountId()).map(CustomerAccount::getBalance).orElse(10L);
            return BalanceResponse.ok(this.ns.getLeaderId(), bal);
        }
        String leaderId = this.ns.getLeaderId();
        if (leaderId == null || leaderId.isBlank()) {
            ShardResolver.Shard shard = this.shardResolver.shardForAccount(req.getAccountId());
            leaderId = this.canonicalLeaderForShard(shard);
        }
        if (leaderId != null && leaderId.equals(this.ns.getSelfNodeId())) {
            if (isLocked(req.getAccountId())) {
                return BalanceResponse.fail(this.ns.getSelfNodeId(), "lock_busy");
            }
            long bal = this.accountRepo.findByName(req.getAccountId()).map(CustomerAccount::getBalance).orElse(10L);
            return BalanceResponse.ok(this.ns.getSelfNodeId(), bal);
        }
        if (leaderId == null || leaderId.isBlank()) {
            return BalanceResponse.fail(null, "no leader known@" + self);
        }
        try {
            int leaderGrpcPort = Integer.parseInt(leaderId.split(":")[1]);
            int leaderHttpPort = GRPC_TO_HTTP.getOrDefault(leaderGrpcPort, 8081);
            URL url = new URL("http://localhost:" + leaderHttpPort + "/api/client/balance");
            HttpURLConnection conn = (HttpURLConnection)url.openConnection();
            conn.setConnectTimeout(2000);
            conn.setReadTimeout(4000);
            conn.setRequestMethod("POST");
            conn.setDoOutput(true);
            conn.setRequestProperty("Content-Type", "application/json");
            byte[] body = this.mapper.writeValueAsBytes((Object)req);
            try (OutputStream os = conn.getOutputStream();){
                os.write(body);
            }
            int code = conn.getResponseCode();
            InputStream is = code >= 200 && code < 300 ? conn.getInputStream() : conn.getErrorStream();
            String resp = ClientController.readAll(is);
            conn.disconnect();
            BalanceResponse reply = (BalanceResponse)this.mapper.readValue(resp, BalanceResponse.class);
            if (reply.getLeaderId() == null || reply.getLeaderId().isBlank()) {
                reply.setLeaderId(leaderId);
            }
            return reply;
        }
        catch (Exception e) {
            log.error("[{}] forward-to-leader {} failed (balance): {}", new Object[]{self, leaderId, e.toString()});
            return BalanceResponse.fail(leaderId, "forward failed@" + self + ": " + e.getMessage());
        }
    }

    private static String readAll(InputStream in) throws IOException {
        if (in == null) {
            return "";
        }
        try (BufferedReader br = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
            String line;
            StringBuilder sb = new StringBuilder();
            while ((line = br.readLine()) != null) {
                sb.append(line);
            }
            return sb.toString();
        }
    }

    private String canonicalLeaderForShard(ShardResolver.Shard shard) {
        if (shard == null) {
            return null;
        }
        return switch (shard) {
            case ShardResolver.Shard.C1 -> "localhost:9091";
            case ShardResolver.Shard.C2 -> "localhost:9094";
            case ShardResolver.Shard.C3 -> "localhost:9097";
            default -> throw new MatchException(null, null);
        };
    }

    private boolean isLocked(String accountId) {
        try {
            ShardResolver.Shard shard = shardResolver.shardForAccount(accountId);
            String shardName = shardResolver.shardName(shard);
            return lockManager.isLocked(shardName, accountId);
        } catch (Exception e) {
            return false;
        }
    }
}
