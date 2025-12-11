package com.distributedsystems.paxos.state;

import com.distributedsystems.paxos.repository.CustomerAccountRepository;
import com.distributedsystems.paxos.repository.TransactionBlockRepository;
import com.distributedsystems.paxos.model.CustomerAccount;
import com.distributedsystems.paxos.model.TransactionBlock;
import com.distributedsystems.paxos.proto.Paxos;
import com.distributedsystems.paxos.proto.Paxos.AcceptEntry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceContext;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

@Component
@Profile("!client")
public class NodeState {
    private static final Logger log = LoggerFactory.getLogger(NodeState.class);

    private final CustomerAccountRepository customerAccountRepository;
    private final TransactionBlockRepository txRepo;
    private final TransactionTemplate txTemplate;
    private final JdbcTemplate jdbcTemplate;
    private final com.distributedsystems.paxos.service.LockManager lockManager;
    private final com.distributedsystems.paxos.service.ShardResolver shardResolver;

    private volatile List<String> initialAccountNames = List.of();

    private volatile List<String> fullMembership = new ArrayList<>();
    private volatile List<String> liveNodes = new ArrayList<>();
    private volatile boolean csvLiveOverrideActive = false;
    // True if this node has been FAILED for the current CSV set.
    private volatile boolean csvFailedForSet = false;

    private volatile String selfNodeId;
    private volatile String leaderId;
    private volatile long highestBallotSeen = -1L;
    private volatile long lastLeaderTrafficTs = System.currentTimeMillis();

    private final AtomicLong nextSeq = new AtomicLong(1);
    private volatile long lastCommittedSeq = 0L;
    private volatile long lastExecutedSeq  = 0L;

    private final List<AcceptEntry> acceptedLog = Collections.synchronizedList(new ArrayList<>());
    private final NavigableMap<Long, TransactionBlock> commitBuffer = new ConcurrentSkipListMap<>();
    private final Set<Long> changedAccounts = ConcurrentHashMap.newKeySet();

    private volatile long lastIssuedBallot = -1L;

    private final AtomicBoolean csvForceFail = new AtomicBoolean(false);
    private final AtomicBoolean timersPaused = new AtomicBoolean(false);

    private final AtomicLong lastElectionActivityAtMillis = new AtomicLong(System.currentTimeMillis());

    @PersistenceContext
    private EntityManager entityManager;

    private volatile long lastPrepareSeenAtMillis = System.currentTimeMillis();

    private volatile long leaderLastCommittedHint = 0L;
    public long getLeaderLastCommittedHint() { return leaderLastCommittedHint; }
    public void setLeaderLastCommittedHint(long v) { leaderLastCommittedHint = Math.max(leaderLastCommittedHint, v); }

    @org.springframework.beans.factory.annotation.Value("${paxos.startupGrace.ms:5000}")
    private long startupGraceMs;
    private volatile long startupGraceUntilMillis;

    // Ensures we auto-flush/seed only once after startup (per process).
    private final AtomicBoolean startupFlushed = new AtomicBoolean(false);

    @Autowired
    public NodeState(CustomerAccountRepository customerAccountRepository,
                     TransactionBlockRepository txRepo,
                     PlatformTransactionManager txManager,
                     JdbcTemplate jdbcTemplate,
                     com.distributedsystems.paxos.service.LockManager lockManager,
                     com.distributedsystems.paxos.service.ShardResolver shardResolver,
                     @Value("${paxos.initialAccounts:1-9000}") String initialAccounts) {
        this.customerAccountRepository = customerAccountRepository;
        this.txRepo = txRepo;
        this.txTemplate = new TransactionTemplate(txManager);
        this.txTemplate.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.jdbcTemplate = jdbcTemplate;
        this.lockManager = lockManager;
        this.shardResolver = shardResolver;
        this.initialAccountNames = parseInitialAccounts(initialAccounts);
    }


    private static String normalize(String id) {
        if (id == null) return null;
        String cleaned = id.replace("\"", "").trim();
        return cleaned.replace("[0:0:0:0:0:0:0:1]", "localhost")
                .replace("127.0.0.1", "localhost")
                .trim();
    }

    public void initSelf(String grpcAddr) {
        this.selfNodeId = normalize(grpcAddr);
        this.lastLeaderTrafficTs = System.currentTimeMillis();
        log.info("NodeState initialized with selfNodeId={}", selfNodeId);
        maybeAutoFlushIfNeeded();
    }

    public synchronized void initClusterMembers(List<String> nodes) {
        if (nodes == null || nodes.isEmpty()) return;

        List<String> norm = nodes.stream().map(NodeState::normalize).toList();

        if (selfNodeId != null && !norm.contains(selfNodeId)) {
            norm = new java.util.ArrayList<>(norm);
            ((java.util.ArrayList<String>) norm).add(selfNodeId);
        }

        if (this.fullMembership.isEmpty()) {
            this.fullMembership = new ArrayList<>(norm);
            log.info("[{}] Full membership initialized: {}", selfNodeId, this.fullMembership);
        }

        if (!csvLiveOverrideActive) {
            this.liveNodes = new ArrayList<>(norm);
            log.info("[{}] Live nodes set to {}", selfNodeId, this.liveNodes);
        }

        this.startupGraceUntilMillis = System.currentTimeMillis() + Math.max(0, startupGraceMs);
        maybeAutoFlushIfNeeded();
    }

    /**
     * On process start, automatically flush/seed the local shard once membership and self id are known.
     */
    private void maybeAutoFlushIfNeeded() {
        if (startupFlushed.get()) return;
        if (selfNodeId == null || fullMembership == null || fullMembership.isEmpty()) return;
        if (!startupFlushed.compareAndSet(false, true)) return;
        try {
            flushAllState();
        } catch (Exception e) {
            log.warn("[{}] Auto-flush on startup failed: {}", selfNodeId, e.getMessage());
        }
    }

    public synchronized void setLiveNodes(List<String> nodes) {
        List<String> norm = (nodes == null) ? List.of() : nodes.stream().map(NodeState::normalize).toList();
        norm = shardOnlyWithSelf(norm);
        if (selfNodeId != null && !norm.contains(selfNodeId)) {
            ArrayList<String> tmp = new ArrayList<>(norm);
            tmp.add(selfNodeId);
            norm = tmp;
        }
        if (this.fullMembership.isEmpty() && !norm.isEmpty()) this.fullMembership = new ArrayList<>(norm);
        this.liveNodes = new ArrayList<>(norm);
        this.csvLiveOverrideActive = false;

        boolean iAmLive = isNodeLive(selfNodeId);
        if (!iAmLive) {
            onBecameInactive("excluded by live set");
        } else {
            csvForceFail.set(false);
            resumeTimers();
            resetLeaderTraffic();
        }

        log.info("[{}] Live nodes set to {} (selfLive={})", selfNodeId, this.liveNodes, iAmLive);
    }

    public synchronized void overrideLiveNodesForCsv(Collection<String> nodes) {
        List<String> norm = (nodes == null) ? List.of() : nodes.stream().map(NodeState::normalize).toList();
        norm = shardOnly(norm);
        this.liveNodes = new ArrayList<>(norm);
        this.csvLiveOverrideActive = true;
        if (this.fullMembership.isEmpty()) this.fullMembership = new ArrayList<>(liveNodes);

        // If this override excluded self, mark as failed for the set.
        csvForceFail.set(!norm.contains(selfNodeId));
        csvFailedForSet = !norm.contains(selfNodeId);
        resumeTimers();
        resetLeaderTraffic();

        log.info("[{}] CSV override: Live nodes -> {} (selfLive={})", selfNodeId, this.liveNodes, isSelfLive());
    }

    public synchronized void removeLiveNodeOverride(String node) {
        String norm = normalize(node);
        if (norm == null || norm.isBlank()) return;
        List<String> live = new ArrayList<>(this.liveNodes);
        live.removeIf(n -> Objects.equals(n, norm));
        if (this.fullMembership.isEmpty()) this.fullMembership = new ArrayList<>(live);
        this.liveNodes = live;
        this.csvLiveOverrideActive = true;

        // If the removed node was the current leader, force a new election by clearing leaderId
        // so the shard will issue a NEW-VIEW. This keeps view-change history accurate when
        // failures are injected via CSV commands.
        if (Objects.equals(norm, this.leaderId)) {
            clearLeader();
            // Force followers to trigger election immediately.
            forceElectionTimerExpire();
        }

        if (norm.equals(selfNodeId)) {
            csvForceFail.set(true);
            markCsvFailedForSet();
            pauseAllTimers();
            log.info("[{}] CSV remove for self → marking failed for set (live set now {})", selfNodeId, this.liveNodes);
        } else {
            csvForceFail.set(false);
            resumeTimers();
            resetLeaderTraffic();
            log.info("[{}] CSV remove node {}; Live nodes -> {} (selfLive={})", selfNodeId, norm, this.liveNodes, isSelfLive());
        }
    }

    public synchronized void addLiveNodeOverride(String node) {
        String norm = normalize(node);
        if (norm == null || norm.isBlank()) return;
        List<String> live = new ArrayList<>(this.liveNodes);
        if (!live.contains(norm)) live.add(norm);
        if (selfNodeId != null && !live.contains(selfNodeId)) live.add(selfNodeId);
        if (this.fullMembership.isEmpty()) this.fullMembership = new ArrayList<>(live);
        this.liveNodes = live;
        this.csvLiveOverrideActive = true;

        boolean iAmLive = isNodeLive(selfNodeId);
        if (Objects.equals(norm, selfNodeId)) {
            clearCsvFailedForSet();
            csvForceFail.set(false);
            resumeTimers();
            resetLeaderTraffic();
        } else if (!iAmLive && Objects.equals(norm, selfNodeId)) {
            recoverAfterSet();
        } else {
            csvForceFail.set(false);
            resetLeaderTraffic();
        }
        log.info("[{}] CSV add node {}; Live nodes -> {} (selfLive={})", selfNodeId, norm, this.liveNodes, isSelfLive());
    }

    public synchronized void clearCsvLiveOverride() {
        if (!fullMembership.isEmpty()) {
            this.liveNodes = new ArrayList<>(fullMembership);
        }
        this.csvLiveOverrideActive = false;
        csvForceFail.set(false);
        log.info("[{}] CSV override cleared. Live nodes -> {}", selfNodeId, this.liveNodes);
    }

    /**
     * Mark this node inactive for the current set: stop timers/elections and step down.
     */
    public synchronized void onBecameInactive(String reason) {
        stepDown(reason);
        pauseAllTimers();
        csvForceFail.set(true);
        leaderId = null;
    }

    public synchronized void flushAllState() {
        LinkedHashSet<String> seeds = new LinkedHashSet<>();
        var selfShard = shardResolver.shardForNode(selfNodeId);

        seeds.addAll(shardSeedRange(selfShard));

        ensureCoreTables();

        disableForeignKeys(true);
        try {
            truncateQuietly("transaction_block");
            truncateQuietly("write_ahead_log");
        } finally {
        disableForeignKeys(false);
        }

        synchronized (acceptedLog) {
            acceptedLog.clear();
        }
        commitBuffer.clear();
        nextSeq.set(1);
        lastCommittedSeq = 0L;
        lastExecutedSeq = 0L;
        leaderLastCommittedHint = 0L;
        lastIssuedBallot = -1L;
        highestBallotSeen = -1L;
        readyForNewWork = true;
        lockManager.releaseAll();
        changedAccounts.clear();
        newViewHistory.clear();

        resetDefaultLeaderView();
        clearCsvFailedForSet();

        log.info("[{}] Local state flushed for new test set (defaultLeader={})", selfNodeId, leaderId);
    }

    private void seedAccounts(Collection<String> accountNames) {
        if (accountNames == null || accountNames.isEmpty()) return;
        List<Object[]> params = new ArrayList<>();
        accountNames.stream()
                .filter(Objects::nonNull)
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .forEach(name -> {
                    try {
                        int id = Integer.parseInt(name);
                        params.add(new Object[]{id, name, 10L});
                    } catch (NumberFormatException ignored) { }
                });
        params.sort(Comparator.comparingInt(a -> ((Number) a[0]).intValue()));
        int batchSize = 500;
        for (int i = 0; i < params.size(); i += batchSize) {
            int end = Math.min(params.size(), i + batchSize);
            doBatchInsert(params.subList(i, end));
        }
    }

    private void doBatchInsert(List<Object[]> params) {
        if (params == null || params.isEmpty()) return;
        jdbcTemplate.batchUpdate(
                "INSERT INTO customer_account (id, name, balance) VALUES (?, ?, ?)",
                params);
    }

    private void disableForeignKeys(boolean disable) {
        try {
            jdbcTemplate.execute("SET FOREIGN_KEY_CHECKS=" + (disable ? "0" : "1"));
        } catch (Exception e) {
            log.warn("[{}] Unable to {} foreign key checks: {}", selfNodeId,
                    disable ? "disable" : "enable", e.getMessage());
        }
    }

    private void truncateQuietly(String table) {
        try {
            jdbcTemplate.execute("TRUNCATE TABLE `" + table + "`");
        } catch (Exception e) {
            log.warn("[{}] Failed to truncate {}: {}", selfNodeId, table, e.getMessage());
        }
    }

    private void ensureCoreTables() {
        try {
            jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS customer_account (
                  id BIGINT NOT NULL,
                  name VARCHAR(128) NOT NULL,
                  balance BIGINT NOT NULL,
                  PRIMARY KEY (id),
                  UNIQUE KEY uk_name (name)
                ) ENGINE=InnoDB;
                """);
        } catch (Exception e) {
            log.warn("[{}] ensureCoreTables: creating customer_account failed: {}", selfNodeId, e.getMessage());
        }

        try {
            jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS transaction_block (
                  id BIGINT NOT NULL AUTO_INCREMENT,
                  sequence BIGINT NOT NULL,
                  client_id VARCHAR(128) NOT NULL,
                  client_ts_millis BIGINT NOT NULL,
                  ballot BIGINT,
                  amount_cents BIGINT,
                  from_account_id VARCHAR(64),
                  to_account_id VARCHAR(64),
                  phase VARCHAR(16),
                  shard VARCHAR(16),
                  committed_at DATETIME(6) NULL,
                  executed_at DATETIME(6) NULL,
                  version BIGINT,
                  PRIMARY KEY (id)
                ) ENGINE=InnoDB;
                """);
        } catch (Exception e) {
            log.warn("[{}] ensureCoreTables: creating transaction_block failed: {}", selfNodeId, e.getMessage());
        }

        try {
            jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS write_ahead_log (
                  id BIGINT NOT NULL AUTO_INCREMENT,
                  sequence BIGINT,
                  client_id VARCHAR(128),
                  client_ts_millis BIGINT,
                  from_account_id VARCHAR(64),
                  to_account_id VARCHAR(64),
                  prev_from_balance BIGINT,
                  prev_to_balance BIGINT,
                  phase VARCHAR(16),
                  created_at DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6),
                  PRIMARY KEY (id)
                ) ENGINE=InnoDB;
                """);
        } catch (Exception e) {
            log.warn("[{}] ensureCoreTables: creating write_ahead_log failed: {}", selfNodeId, e.getMessage());
        }

        // Patch missing columns/indexes on existing tables (handles partially created schemas).
        ensureColumn("transaction_block", "sequence", "BIGINT NOT NULL");
        ensureColumn("transaction_block", "client_id", "VARCHAR(128) NOT NULL");
        ensureColumn("transaction_block", "client_ts_millis", "BIGINT NOT NULL");
        ensureColumn("transaction_block", "committed_at", "DATETIME(6) NULL");
        ensureColumn("transaction_block", "executed_at", "DATETIME(6) NULL");
        ensureColumn("transaction_block", "phase", "VARCHAR(16)");
        ensureColumn("transaction_block", "shard", "VARCHAR(16)");
        ensureColumn("transaction_block", "amount_cents", "BIGINT");
        ensureColumn("transaction_block", "from_account_id", "VARCHAR(64)");
        ensureColumn("transaction_block", "to_account_id", "VARCHAR(64)");
        ensureColumn("transaction_block", "ballot", "BIGINT");
        ensureIndex("transaction_block", "uk_sequence", "ALTER TABLE `transaction_block` ADD UNIQUE KEY uk_sequence (sequence)");
        ensureIndex("transaction_block", "uk_client_op", "ALTER TABLE `transaction_block` ADD UNIQUE KEY uk_client_op (client_id, client_ts_millis)");

        ensureColumn("write_ahead_log", "sequence", "BIGINT");
        ensureColumn("write_ahead_log", "client_id", "VARCHAR(128)");
        ensureColumn("write_ahead_log", "client_ts_millis", "BIGINT");
    }

    private void ensureColumn(String table, String column, String ddl) {
        try {
            Integer cnt = jdbcTemplate.queryForObject("""
                SELECT COUNT(*) FROM information_schema.columns
                WHERE table_schema = DATABASE() AND table_name = ? AND column_name = ?""",
                    Integer.class, table, column);
            if (cnt != null && cnt == 0) {
                jdbcTemplate.execute("ALTER TABLE `" + table + "` ADD COLUMN `" + column + "` " + ddl);
                log.info("[{}] ensureCoreTables: added column {} to {}", selfNodeId, column, table);
            }
        } catch (Exception e) {
            log.warn("[{}] ensureCoreTables: unable to add column {} to {}: {}", selfNodeId, column, table, e.getMessage());
        }
    }

    private void ensureIndex(String table, String indexName, String createSql) {
        try {
            Integer cnt = jdbcTemplate.queryForObject("""
                SELECT COUNT(*) FROM information_schema.statistics
                WHERE table_schema = DATABASE() AND table_name = ? AND index_name = ?""",
                    Integer.class, table, indexName);
            if (cnt != null && cnt == 0) {
                jdbcTemplate.execute(createSql);
                log.info("[{}] ensureCoreTables: added index {} on {}", selfNodeId, indexName, table);
            }
        } catch (Exception e) {
            log.warn("[{}] ensureCoreTables: unable to add index {} on {}: {}", selfNodeId, indexName, table, e.getMessage());
        }
    }

    private static List<String> parseInitialAccounts(String raw) {
        if (raw == null || raw.isBlank()) return List.of();
        LinkedHashSet<String> out = new LinkedHashSet<>();
        for (String token : raw.split(",")) {
            String trimmed = token.trim();
            if (trimmed.isEmpty()) continue;
            if (trimmed.matches("\\d+\\s*-\\s*\\d+")) {
                String[] parts = trimmed.split("-");
                int start = Integer.parseInt(parts[0].trim());
                int end = Integer.parseInt(parts[1].trim());
                if (start > end) { int tmp = start; start = end; end = tmp; }
                for (int i = start; i <= end; i++) {
                    out.add(String.valueOf(i));
                }
            } else {
                out.add(trimmed);
            }
        }
        return List.copyOf(out);
    }

    private List<String> shardSeedRange(com.distributedsystems.paxos.service.ShardResolver.Shard shard) {
        int start, end;
        switch (shard) {
            case C1 -> { start = 1; end = 3000; }
            case C2 -> { start = 3001; end = 6000; }
            case C3 -> { start = 6001; end = 9000; }
            default -> { start = 1; end = 0; }
        }
        List<String> out = new ArrayList<>();
        if (end >= start && start > 0) {
            for (int i = start; i <= end; i++) out.add(String.valueOf(i));
        }
        return out;
    }

    public String getSelfNodeId() { return selfNodeId; }

    public List<String> getLiveNodes() { return new ArrayList<>(liveNodes); }
    public List<String> getLiveShardPeers() { return livePeers(); }
    public int shardClusterSize() { return shardOnly(this.liveNodes).size(); }
    public com.distributedsystems.paxos.service.ShardResolver getShardResolver() { return this.shardResolver; }

    public List<String> getFullMembership() { return new ArrayList<>(fullMembership); }

    public boolean isNodeLive(String nodeId) {
        List<String> ls = this.liveNodes;
        return nodeId != null && ls != null && !ls.isEmpty() && ls.contains(nodeId);
    }

    public boolean isSelfLive() { return isNodeLive(selfNodeId); }

    public List<String> livePeers() {
        List<String> ls = new ArrayList<>(shardOnly(getLiveNodes()));
        ls.removeIf(n -> Objects.equals(n, selfNodeId));
        return ls;
    }

    public boolean shouldSendTo(String peer) { return isNodeLive(peer); }

    public synchronized void setLeaderId(String id) { this.leaderId = id; }
    public String getLeaderId() { return leaderId; }
    public void clearLeader() { this.leaderId = null; }
    public boolean isLeader() { return selfNodeId != null && selfNodeId.equals(leaderId); }
    public String getCurrentLeaderForShard(com.distributedsystems.paxos.service.ShardResolver.Shard shard) {
        if (shard == null) return null;
        try {
            String known = this.leaderId;
            if (known != null && shardResolver.shardForNode(known) == shard) return known;
            return switch (shard) {
                case C1 -> "localhost:9091";
                case C2 -> "localhost:9094";
                case C3 -> "localhost:9097";
            };
        } catch (Exception e) {
            return null;
        }
    }

    public int clusterSize() {
        List<String> ls = shardOnly(this.liveNodes);
        return (ls == null || ls.isEmpty()) ? 1 : ls.size();
    }

    public int quorum() {
        int n = clusterSize();
        return (n / 2) + 1;
    }


    public long getHighestBallotSeen() { return highestBallotSeen; }
    public void updateHighestBallot(long b) { this.highestBallotSeen = Math.max(highestBallotSeen, b); }

    public void resetLeaderTraffic() { this.lastLeaderTrafficTs = System.currentTimeMillis(); }
    public void forceElectionTimerExpire() { this.lastLeaderTrafficTs = 0L; }

    public boolean isFollowerTimerExpired(long timeoutMs) {
        long now = System.currentTimeMillis();
        if (now < startupGraceUntilMillis) return true;   // allow instant PREPARE at boot
        long last = this.lastLeaderTrafficTs;
        return (now - last) > Math.max(250L, timeoutMs);
    }

    public boolean electionTimeoutExpired(long baseMs, long jitterMs) {
        if (areTimersPaused() || isForceFailedForSet()) return false;
        long elapsed = System.currentTimeMillis() - lastLeaderTrafficTs;
        long timeout = baseMs + (jitterMs > 0 ? new Random().nextInt((int) jitterMs) : 0);
        return elapsed > timeout;
    }

    public void touchLastElectionActivityNow() {
        long now = System.currentTimeMillis();
        lastElectionActivityAtMillis.set(now);
        lastPrepareSeenAtMillis = now;
    }


    public void failForCurrentSet() {
        csvForceFail.set(true);
        markCsvFailedForSet();
        pauseAllTimers();
    }

    public void recoverAfterSet() {
        csvForceFail.set(false);
        clearCsvFailedForSet();
        resumeTimers();
        lockManager.releaseAll();
        changedAccounts.clear();
    }

    public boolean isForceFailedForSet() { return csvForceFail.get(); }
    public void pauseAllTimers() { timersPaused.set(true); }

    public void resumeTimers() {
        timersPaused.set(false);
        resetElectionTimer();
    }

    public boolean areTimersPaused() { return timersPaused.get(); }

    /**
     * True if this node must behave as failed for the current CSV set.
     * Used by RPC handlers to drop messages.
     */
    public boolean isUnavailableForSet() {
        // Unavailable if explicitly failed for the set or not live for the set.
        if (csvFailedForSet) return true;
        return !isSelfLive();
    }

    public void markCsvFailedForSet() { this.csvFailedForSet = true; }
    public void clearCsvFailedForSet() { this.csvFailedForSet = false; }
    public boolean isCsvFailedForSet() { return csvFailedForSet; }

    private void resetElectionTimer() {
        touchLastElectionActivityNow();
    }

    public void markAccountChanged(String accountName) {
        if (accountName == null || accountName.isBlank()) return;
        try {
            long id = Long.parseLong(accountName);
            changedAccounts.add(id);
        } catch (NumberFormatException ignored) { }
    }

    public Set<Long> snapshotChangedAccounts() {
        return new HashSet<>(changedAccounts);
    }

    public synchronized void stepDown(String reason) {
        if (isLeader()) {
            log.warn("[{}] stepping down: {}", selfNodeId, reason);
        }
        clearLeader();
    }


    public List<AcceptEntry> getAcceptedLog() {
        synchronized (acceptedLog) {
            return new ArrayList<>(acceptedLog);
        }
    }

    public synchronized List<AcceptEntry> mergeAcceptedLogs(List<AcceptEntry> all) {
        if (all == null || all.isEmpty()) return List.of();
        Map<Long, AcceptEntry> merged = new HashMap<>();
        for (AcceptEntry e : all) {
            long seq = e.getSequence().getValue();
            AcceptEntry cur = merged.get(seq);
            if (cur == null || e.getBallot().getNumber() > cur.getBallot().getNumber()) {
                merged.put(seq, e);
            }
        }
        return merged.values().stream()
                .sorted(Comparator.comparingLong(a -> a.getSequence().getValue()))
                .toList();
    }

    public synchronized List<AcceptEntry> insertNoOpForGaps(List<AcceptEntry> merged, long ballot, String leaderId) {
        if (merged == null || merged.isEmpty()) return List.of();
        long maxSeq = merged.getLast().getSequence().getValue();

        Map<Long, AcceptEntry> bySeq = merged.stream()
                .collect(Collectors.toMap(e -> e.getSequence().getValue(), e -> e));

        List<AcceptEntry> filled = new ArrayList<>((int) maxSeq);
        for (long s = 1; s <= maxSeq; s++) {
            AcceptEntry e = bySeq.get(s);
            if (e != null) {
                filled.add(e);
            } else {
                AcceptEntry noop = AcceptEntry.newBuilder()
                        .setSequence(Paxos.Sequence.newBuilder().setValue(s))
                        .setBallot(Paxos.Ballot.newBuilder()
                                .setNumber(ballot)
                                .setProposer(Paxos.NodeId.newBuilder().setId(leaderId)))
                        .setRequest(Paxos.ClientRequest.newBuilder()
                                .setClientId("noop-client")
                                .setTimestamp(System.currentTimeMillis())
                                .setValue(Paxos.ClientRequestValue.newBuilder())) // empty op
                        .setShard(shardResolver.shardName(shardResolver.shardForNode(selfNodeId)))
                        .build();
                filled.add(noop);
            }
        }
        return filled;
    }

    public synchronized void replaceCommittedLog(List<AcceptEntry> entries) {
        acceptedLog.clear();
        if (entries != null && !entries.isEmpty()) {
            acceptedLog.addAll(entries);
            long maxSeq = entries.stream().mapToLong(e -> e.getSequence().getValue()).max().orElse(0L);
            lastCommittedSeq = Math.max(lastCommittedSeq, maxSeq);
            nextSeq.set(lastCommittedSeq + 1);
        } else {
            nextSeq.set(Math.max(nextSeq.get(), lastCommittedSeq + 1));
        }
        log.info("[{}] replaceCommittedLog: acceptedEntries={}, lastCommittedSeq={}",
                selfNodeId, acceptedLog.size(), lastCommittedSeq);
    }


    public TransactionBlock appendAccepted(TransactionBlock candidate) {
        if (candidate == null) return null;
        try {
            return txTemplate.execute(status -> {
                // Fast-path idempotence checks before attempting insert.
                TransactionBlock bySeq = txRepo.findBySequence(candidate.getSequence()).orElse(null);
                if (bySeq != null) return bySeq;

                TransactionBlock byClientOp = txRepo.findByClientIdAndClientTsMillis(
                        candidate.getClientId(), candidate.getClientTsMillis()).orElse(null);
                if (byClientOp != null) return byClientOp;

                try {
                    // saveAndFlush to surface constraint violations inside this try.
                    return txRepo.saveAndFlush(candidate);
                } catch (DataIntegrityViolationException e) {
                    // Mark rollback for this txn; we'll reconcile outside.
                    status.setRollbackOnly();
                    return null;
                }
            });
        } catch (org.springframework.transaction.UnexpectedRollbackException | DataIntegrityViolationException e) {
            // Constraint violation made the transaction rollback; treat as idempotent.
            entityManager.clear();
            TransactionBlock existing = txRepo.findByClientIdAndClientTsMillis(
                    candidate.getClientId(), candidate.getClientTsMillis())
                    .or(() -> txRepo.findBySequence(candidate.getSequence()))
                    .orElse(null);
            if (existing != null && !sameOp(existing, candidate)) {
                log.warn("[{}] appendAccepted: duplicate client-op conflicts with existing row: existing seq={} clientOp=({},{}) vs incoming seq={}",
                        selfNodeId, existing.getSequence(), existing.getClientId(), existing.getClientTsMillis(),
                        candidate.getSequence());
            }
            return existing;
        }
    }

    private static boolean sameOp(TransactionBlock a, TransactionBlock b) {
        if (a == null || b == null) return false;
        return Objects.equals(a.getClientId(), b.getClientId())
                && Objects.equals(a.getClientTsMillis(), b.getClientTsMillis())
                && Objects.equals(a.getFromAccountId(), b.getFromAccountId())
                && Objects.equals(a.getToAccountId(), b.getToAccountId())
                && Objects.equals(a.getAmountCents(), b.getAmountCents());
    }

    public synchronized void markCommitted(long seq, TransactionBlock maybeBlock) {
        TransactionBlock block = txRepo.findBySequence(seq).orElseGet(() -> {
            TransactionBlock b = (maybeBlock != null) ? maybeBlock : new TransactionBlock();
            b.setSequence(seq);
            return txRepo.save(b);
        });

        if (block.getCommittedAt() == null) {
            block.setCommittedAt(Instant.now());
            txRepo.save(block);
        }

        lastCommittedSeq = Math.max(lastCommittedSeq, seq);
        commitBuffer.put(seq, block);
    }

    public synchronized void executeReady() {
        while (true) {
            long next = lastExecutedSeq + 1;
            TransactionBlock tb = commitBuffer.get(next);

            if (tb == null) {
                log.debug("[{}] executeReady: next seq {} not in buffer", selfNodeId, next);
                break;
            }
            if (tb.getCommittedAt() == null) {
                log.debug("[{}] executeReady: seq {} not committed yet", selfNodeId, next);
                break;
            }
            if (tb.getExecutedAt() != null) {
                commitBuffer.remove(next);
                lastExecutedSeq = next;
                continue;
            }

            if ("PHASE_PREPARE".equals(tb.getPhase())) {
                // Do not apply during prepare; wait for commit/abort to replace this entry.
                log.debug("[{}] executeReady: seq {} in PREPARE phase; waiting for final decision", selfNodeId, next);
                break;
            }

            boolean ok = applyAndMarkExecutedInTx(tb);
            if (!ok) {
                log.warn("[{}] executeReady: seq {} apply failed; will retry later", selfNodeId, next);
                break;
            }

            TransactionBlock refreshed = txRepo.findBySequence(next).orElse(tb);
            if (refreshed.getExecutedAt() == null) {
                log.warn("[{}] executeReady: seq {} executedAt still null after apply; stopping to retry", selfNodeId, next);
                break;
            }

            lastExecutedSeq = next;
            commitBuffer.remove(next);
            log.info("[{}] Executed seq={}", selfNodeId, next);
        }
    }

    private boolean applyAndMarkExecutedInTx(TransactionBlock tb) {
        try {
            txTemplate.execute(status -> {
                TransactionBlock row = txRepo.findBySequence(tb.getSequence()).orElse(tb);

                if (row.getExecutedAt() != null) return null; // idempotent

                apply(row.getFromAccountId(), row.getToAccountId(), row.getAmountCents());

                row.setExecutedAt(Instant.now());
                txRepo.save(row);
                return null;
            });
            return true;
        } catch (Exception e) {
            log.error("[{}] applyAndMarkExecutedInTx: seq={} failed: {}", selfNodeId, tb.getSequence(), e.toString(), e);
            return false;
        }
    }

    private void apply(String from, String to, long amount) {
        CustomerAccount a = customerAccountRepository.findByName(from)
                .orElseGet(() -> {
                    CustomerAccount acc = new CustomerAccount();
                    acc.setName(from);
                    acc.setBalance(10L);
                    return customerAccountRepository.save(acc);
                });
        CustomerAccount b = customerAccountRepository.findByName(to)
                .orElseGet(() -> {
                    CustomerAccount acc = new CustomerAccount();
                    acc.setName(to);
                    acc.setBalance(10L);
                    return customerAccountRepository.save(acc);
                });

        a.setBalance(a.getBalance() - amount);
        b.setBalance(b.getBalance() + amount);

        customerAccountRepository.save(a);
        customerAccountRepository.save(b);
    }



    public long nextProposalSeq() { return nextSeq.getAndIncrement(); }
    public long getLastCommittedSeq() { return lastCommittedSeq; }
    public long getLastExecutedSeq() { return lastExecutedSeq; }

    public long getLastPrepareSeenAtMillis() { return lastPrepareSeenAtMillis; }
    public void markPrepareSeenNow() { this.lastPrepareSeenAtMillis = System.currentTimeMillis(); }


    private volatile boolean readyForNewWork = true;

    private final Deque<Map<String,Object>> newViewHistory = new ArrayDeque<>();


    public synchronized void recordNewView(String leader, long ballot, List<Paxos.AcceptEntry> entries) {
        List<Long> seqs = new ArrayList<>();
        if (entries != null) {
            for (Paxos.AcceptEntry e : entries) {
                try {
                    seqs.add(e.getSequence().getValue());
                } catch (Exception ignored) { }
            }
        }
        newViewHistory.addLast(Map.of(
                "leader", leader,
                "ballot", ballot,
                "entries", (entries == null) ? 0 : entries.size(),
                "entryList", entries,
                "seqs", seqs,
                "ts", System.currentTimeMillis()
        ));
    }


    private final Deque<AcceptEntry> deferredQueue = new ArrayDeque<>();

    public void enqueueDeferred(AcceptEntry e) {
        log.info("[{}] Queued deferred transaction seq={} (clientId={}, from={}, to={}, amount={})",
                selfNodeId, e.getSequence().getValue(),
                e.getRequest().getClientId(),
                e.getRequest().getValue().getTransfer().getFrom(),
                e.getRequest().getValue().getTransfer().getTo(),
                e.getRequest().getValue().getTransfer().getAmount());
        deferredQueue.add(e);
    }

    public List<AcceptEntry> drainDeferred() {
        List<AcceptEntry> list = new ArrayList<>(deferredQueue);
        deferredQueue.clear();
        return list;
    }

    public boolean hasDeferred() { return !deferredQueue.isEmpty(); }

    public synchronized List<Map<String,Object>> getNewViewHistory() {
        return new ArrayList<>(newViewHistory);
    }

    private List<String> shardOnly(List<String> nodes) {
        if (nodes == null) return List.of();
        try {
            var selfShard = shardResolver.shardForNode(selfNodeId);
            if (selfShard == null) return new ArrayList<>(nodes);
            return nodes.stream()
                    .filter(n -> shardResolver.shardForNode(n) == selfShard)
                    .collect(java.util.stream.Collectors.toCollection(ArrayList::new));
        } catch (Exception e) {
            return new ArrayList<>(nodes);
        }
    }

    private List<String> shardOnlyWithSelf(List<String> nodes) {
        List<String> filtered = shardOnly(nodes);
        // Respect the CSV/liveset as-is; do NOT auto-add self when excluded.
        return new ArrayList<>(filtered);
    }

    private void resetDefaultLeaderView() {
        this.highestBallotSeen = 0L;
        this.lastIssuedBallot = 0L;
        this.leaderId = defaultLeaderForSelfShard();
        this.lastLeaderTrafficTs = System.currentTimeMillis();
        resetElectionTimer();
    }

    private String defaultLeaderForSelfShard() {
        try {
            var shard = shardResolver.shardForNode(selfNodeId);
            if (shard == null) return "localhost:9091";
            return switch (shard) {
                case C1 -> "localhost:9091";
                case C2 -> "localhost:9094";
                case C3 -> "localhost:9097";
            };
        } catch (Exception e) {
            return "localhost:9091";
        }
    }
}
