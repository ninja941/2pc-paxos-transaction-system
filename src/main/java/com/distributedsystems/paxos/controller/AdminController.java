/*
 * Decompiled with CFR 0.152.
 * 
 * Could not load the following classes:
 *  org.slf4j.Logger
 *  org.slf4j.LoggerFactory
 *  org.springframework.context.annotation.Lazy
 *  org.springframework.context.annotation.Profile
 *  org.springframework.http.ResponseEntity
 *  org.springframework.jdbc.core.JdbcTemplate
 *  org.springframework.web.bind.annotation.DeleteMapping
 *  org.springframework.web.bind.annotation.GetMapping
 *  org.springframework.web.bind.annotation.PathVariable
 *  org.springframework.web.bind.annotation.PostMapping
 *  org.springframework.web.bind.annotation.RequestBody
 *  org.springframework.web.bind.annotation.RestController
 */
package com.distributedsystems.paxos.controller;

import com.distributedsystems.paxos.csvStimulatorService.CSVScenarioConcurrentService;
import com.distributedsystems.paxos.repository.CustomerAccountRepository;
import com.distributedsystems.paxos.service.DBMaintenanceService;
import com.distributedsystems.paxos.service.PerformanceTracker;
import com.distributedsystems.paxos.service.ReshardingService;
import com.distributedsystems.paxos.service.TwoPhaseCommitImpl;
import com.distributedsystems.paxos.service.phaseServiceImpl.LeaderElectionImpl;
import com.distributedsystems.paxos.service.phaseServiceImpl.RecoveryServiceImpl;
import com.distributedsystems.paxos.state.NodeState;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Lazy;
import org.springframework.context.annotation.Profile;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
@Profile(value={"!client"})
public class AdminController {
    private static final Logger log = LoggerFactory.getLogger(AdminController.class);
    private final NodeState ns;
    private final PerformanceTracker perf;
    private final TwoPhaseCommitImpl twoPhaseCommit;
    private final ReshardingService reshardingService;
    private final RecoveryServiceImpl catchup;
    private final CustomerAccountRepository accountRepo;
    private final CSVScenarioConcurrentService csvRunner;
    private final DBMaintenanceService dbMaintenanceService;
    private final JdbcTemplate jdbcTemplate;
    private final LeaderElectionImpl leaderElection;

    public AdminController(NodeState ns, PerformanceTracker perf, TwoPhaseCommitImpl twoPhaseCommit, ReshardingService reshardingService, @Lazy RecoveryServiceImpl catchup, CustomerAccountRepository accountRepo, CSVScenarioConcurrentService csvRunner, DBMaintenanceService dbMaintenanceService, JdbcTemplate jdbcTemplate, LeaderElectionImpl leaderElection) {
        this.ns = ns;
        this.perf = perf;
        this.twoPhaseCommit = twoPhaseCommit;
        this.reshardingService = reshardingService;
        this.catchup = catchup;
        this.accountRepo = accountRepo;
        this.csvRunner = csvRunner;
        this.dbMaintenanceService = dbMaintenanceService;
        this.jdbcTemplate = jdbcTemplate;
        this.leaderElection = leaderElection;
    }

    @PostMapping(value={"/admin/csv/live"})
    public ResponseEntity<Void> csvLive(@RequestBody Collection<String> live) {
        this.ns.overrideLiveNodesForCsv(live);
        log.info("[{}] CSV override: Live nodes -> {} (selfLive={})", new Object[]{this.ns.getSelfNodeId(), this.ns.getLiveNodes(), this.ns.isSelfLive()});
        this.leaderElection.handleMembershipChanged(this.ns.getLiveNodes());
        return ResponseEntity.ok().build();
    }

    @PostMapping(value={"/admin/csv/remove"})
    public ResponseEntity<Void> csvRemove(@RequestBody String node) {
        this.ns.removeLiveNodeOverride(node);
        this.leaderElection.handleMembershipChanged(this.ns.getLiveNodes());
        return ResponseEntity.ok().build();
    }

    @PostMapping(value={"/admin/csv/add"})
    public ResponseEntity<Void> csvAdd(@RequestBody String node) {
        this.ns.addLiveNodeOverride(node);
        this.leaderElection.handleMembershipChanged(this.ns.getLiveNodes());
        try {
            this.catchup.pollOnce();
        } catch (Exception e) {
            log.warn("[{}] CSV add catch-up failed: {}", this.ns.getSelfNodeId(), e.toString());
        }
        return ResponseEntity.ok().build();
    }

    @PostMapping(value={"/admin/csv/clear"})
    public ResponseEntity<Void> csvClear() {
        this.ns.clearCsvLiveOverride();
        this.leaderElection.handleMembershipChanged(this.ns.getLiveNodes());
        return ResponseEntity.ok().build();
    }

    @PostMapping(value={"/admin/flush"})
    public ResponseEntity<Void> flushState() {
        this.ns.flushAllState();
        this.perf.reset();
        this.twoPhaseCommit.resetShardSequences();
        return ResponseEntity.ok().build();
    }

    @PostMapping(value={"/admin/pause"})
    public ResponseEntity<Void> pause() {
        this.ns.pauseAllTimers();
        return ResponseEntity.ok().build();
    }

    @PostMapping(value={"/admin/resume"})
    public ResponseEntity<Void> resume() {
        this.ns.resumeTimers();
        return ResponseEntity.ok().build();
    }

    @PostMapping(value={"/admin/lf"})
    public ResponseEntity<Void> lf() {
        this.ns.failForCurrentSet();
        return ResponseEntity.ok().build();
    }

    @PostMapping(value={"/admin/recover"})
    public ResponseEntity<Void> recover() {
        try {
            this.catchup.pollOnce();
        }
        catch (Exception e) {
            log.warn("[{}] recover catch-up failed: {}", (Object)this.ns.getSelfNodeId(), (Object)e.toString());
        }
        return ResponseEntity.ok().build();
    }

    @PostMapping(value={"/admin/clearLeader"})
    public ResponseEntity<Void> clearLeader() {
        this.ns.clearLeader();
        return ResponseEntity.ok().build();
    }

    @GetMapping(value={"/admin/whois"})
    public ResponseEntity<String> whois() {
        String leader = this.ns.getLeaderId();
        return ResponseEntity.ok(leader == null ? "" : leader);
    }

    @PostMapping(value={"/admin/reshard"})
    public ResponseEntity<Map<String, Object>> printReshard() {
        List<ReshardingService.ReshardMove> moves = this.reshardingService.computeAndApplyResharding(this.csvRunner.getLastSetOps());
        return ResponseEntity.ok(Map.of("moves", moves));
    }

    @PostMapping(value={"/admin/reshardMapping"})
    public ResponseEntity<Void> upsertReshardMapping(@RequestBody List<ReshardingService.ReshardMove> moves) {
        this.reshardingService.upsertMappings(moves);
        return ResponseEntity.ok().build();
    }

    @PostMapping(value={"/admin/clearDB"})
    public ResponseEntity<Void> clearDb() {
        this.dbMaintenanceService.clearAllTables();
        return ResponseEntity.ok().build();
    }

    @PostMapping(value={"/admin/reset-db"})
    public ResponseEntity<Void> resetDb() {
        this.dbMaintenanceService.clearAllTables();
        return ResponseEntity.ok().build();
    }

    @PostMapping(value={"/admin/setBalance"})
    public ResponseEntity<Void> setBalance(@RequestBody Map<String, Object> payload) {
        try {
            long id = Long.parseLong(String.valueOf(payload.get("id")));
            long bal = Long.parseLong(String.valueOf(payload.get("balance")));
            String name = payload.getOrDefault("name", String.valueOf(id)).toString();
            this.jdbcTemplate.update("INSERT INTO customer_account (id, name, balance) VALUES (?,?,?) ON DUPLICATE KEY UPDATE name=VALUES(name), balance=VALUES(balance)", new Object[]{id, name, bal});
        }
        catch (Exception e) {
            log.warn("setBalance failed: {}", (Object)e.toString());
        }
        return ResponseEntity.ok().build();
    }

    @GetMapping(value={"/admin/account/{id}"})
    public ResponseEntity<Map<String, Object>> getAccount(@PathVariable(value="id") long id) {
        return this.accountRepo.findById(id).map(acc -> {
            Map<String, Object> m = new HashMap<>();
            m.put("id", acc.getId());
            m.put("name", acc.getName());
            m.put("balance", acc.getBalance());
            return ResponseEntity.<Map<String, Object>>ok(m);
        }).orElseGet(() -> ResponseEntity.notFound().build());
    }

    @GetMapping(value={"/admin/account/byName/{name}"})
    public ResponseEntity<Map<String, Object>> getAccountByName(@PathVariable(value="name") String name) {
        return this.accountRepo.findByName(name).map(acc -> {
            Map<String, Object> m = new HashMap<>();
            m.put("id", acc.getId());
            m.put("name", acc.getName());
            m.put("balance", acc.getBalance());
            return ResponseEntity.<Map<String, Object>>ok(m);
        }).orElseGet(() -> ResponseEntity.notFound().build());
    }


    @DeleteMapping(value={"/admin/account/{id}"})
    public ResponseEntity<Void> deleteAccount(@PathVariable(value="id") long id) {
        try {
            this.accountRepo.deleteById(id);
        }
        catch (Exception e) {
            log.warn("deleteAccount failed for {}: {}", (Object)id, (Object)e.toString());
        }
        return ResponseEntity.ok().build();
    }

    @DeleteMapping(value={"/admin/account/byName/{name}"})
    public ResponseEntity<Void> deleteAccountByName(@PathVariable(value="name") String name) {
        try {
            this.accountRepo.findByName(name).ifPresent(acc -> this.accountRepo.deleteById(acc.getId()));
        }
        catch (Exception e) {
            log.warn("deleteAccountByName failed for {}: {}", (Object)name, (Object)e.toString());
        }
        return ResponseEntity.ok().build();
    }
}
