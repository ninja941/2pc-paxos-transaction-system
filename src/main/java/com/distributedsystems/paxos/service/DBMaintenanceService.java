package com.distributedsystems.paxos.service;

import com.distributedsystems.paxos.repository.ReshardMappingRepository;
import com.distributedsystems.paxos.service.ShardRoutingService;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import com.distributedsystems.paxos.state.NodeState;

@Service
@Profile("!client")
public class DBMaintenanceService {
    private static final Logger log = LoggerFactory.getLogger(DBMaintenanceService.class);
    private final JdbcTemplate jdbcTemplate;
    private final ReshardMappingRepository reshardMappingRepository;
    private final NodeState nodeState;
    private final ShardResolver shardResolver;
    private final ShardRoutingService routingService;
    private final int benchmarkResetBalance;
    private final boolean benchmarkResetEnabled;
    private boolean startupMappingReset = false;

    public DBMaintenanceService(JdbcTemplate jdbcTemplate,
                                ReshardMappingRepository reshardMappingRepository,
                                NodeState nodeState,
                                ShardResolver shardResolver,
                                ShardRoutingService routingService,
                                @org.springframework.beans.factory.annotation.Value("${paxos.benchmark.reset-balance:10}") int benchmarkResetBalance,
                                @org.springframework.beans.factory.annotation.Value("${paxos.benchmark.reset-enabled:true}") boolean benchmarkResetEnabled) {
        this.jdbcTemplate = jdbcTemplate;
        this.reshardMappingRepository = reshardMappingRepository;
        this.nodeState = nodeState;
        this.shardResolver = shardResolver;
        this.routingService = routingService;
        this.benchmarkResetBalance = benchmarkResetBalance;
        this.benchmarkResetEnabled = benchmarkResetEnabled;
    }

    @PostConstruct
    public void ensureSchema() {
        createTransactionBlockTableIfNeeded();
        createWriteAheadLogTableIfNeeded();
        createReplicaLogTableIfNeeded();
        createCheckpointTableIfNeeded();
        createReshardMappingTableIfNeeded();
        createCustomerAccountTableIfNeeded();
        ensureColumnExists("transaction_block", "sequence", "BIGINT");
        ensureColumnExists("transaction_block", "client_id", "VARCHAR(128)");
        ensureColumnExists("transaction_block", "client_ts_millis", "BIGINT");
        ensureColumnExists("transaction_block", "committed_at", "DATETIME(6) NULL");
        ensureColumnExists("transaction_block", "executed_at", "DATETIME(6) NULL");
        ensureColumnExists("transaction_block", "phase", "VARCHAR(16)");
        ensureColumnExists("transaction_block", "shard", "VARCHAR(16)");
        ensureColumnExists("transaction_block", "ballot", "BIGINT");
        ensureColumnExists("transaction_block", "amount_cents", "BIGINT");
        ensureColumnExists("transaction_block", "from_account_id", "VARCHAR(64)");
        ensureColumnExists("transaction_block", "to_account_id", "VARCHAR(64)");
        ensureColumnExists("transaction_block", "version", "BIGINT");
        ensureColumnExists("write_ahead_log", "sequence", "BIGINT");
        ensureColumnExists("write_ahead_log", "client_id", "VARCHAR(128)");
        ensureColumnExists("write_ahead_log", "client_ts_millis", "BIGINT");
        ensureColumnExists("write_ahead_log", "from_account_id", "VARCHAR(64)");
        ensureColumnExists("write_ahead_log", "to_account_id", "VARCHAR(64)");
        ensureColumnExists("write_ahead_log", "prev_from_balance", "BIGINT");
        ensureColumnExists("write_ahead_log", "prev_to_balance", "BIGINT");
        ensureColumnExists("write_ahead_log", "phase", "VARCHAR(16)");
        ensureColumnExists("write_ahead_log", "created_at", "DATETIME(6)");
        ensureColumnExists("replica_log", "sequence", "BIGINT");
        ensureColumnExists("replica_log", "entry", "TEXT");
        ensureColumnExists("replica_log", "created_at", "DATETIME(6)");
        ensureColumnExists("checkpoint_table", "sequence", "BIGINT");
        ensureColumnExists("checkpoint_table", "snapshot", "LONGBLOB");
        ensureColumnExists("checkpoint_table", "created_at", "DATETIME(6)");
        ensureColumnExists("reshard_mapping", "account_id", "BIGINT");
        ensureColumnExists("reshard_mapping", "from_shard", "VARCHAR(32)");
        ensureColumnExists("reshard_mapping", "to_shard", "VARCHAR(32)");

        ensureUniqueIndex("transaction_block", "uk_sequence", "sequence");
        ensureUniqueIndex("transaction_block", "uk_client_op", "client_id, client_ts_millis");

        resetMappingToDefaultOnStartup();
    }

    @Transactional
    public void clearAllTables() {
        String url = "";
        try (var conn = jdbcTemplate.getDataSource() == null ? null : jdbcTemplate.getDataSource().getConnection()) {
            if (conn != null) {
                url = conn.getMetaData().getURL();
            }
        } catch (Exception ignored) {
            // best-effort for logging only
        }
        log.info("DBMaintenanceService: clearAllTables using URL={}", url);

        try {
            jdbcTemplate.execute("SET FOREIGN_KEY_CHECKS=0");
            truncateStrict("transaction_block");
            truncateStrict("write_ahead_log");
            truncateStrict("replica_log");
            truncateStrict("checkpoint_table");
            truncateStrict("customer_account");
            if (benchmarkResetEnabled) {
                repopulateAccounts();
            } else {
                log.info("DBMaintenanceService: repopulateAccounts skipped (benchmark reset disabled)");
            }
        } finally {
            try {
                jdbcTemplate.execute("SET FOREIGN_KEY_CHECKS=1");
            } catch (Exception e) {
                log.warn("DBMaintenanceService: re-enable FK checks failed: {}", e.getMessage());
            }
        }
        log.info("DBMaintenanceService: truncated core tables (transaction_block, write_ahead_log, replica_log, checkpoint_table, customer_account)");
    }

    private void resetMappingToDefaultOnStartup() {
        if (startupMappingReset) return;
        try {
            truncateStrict("reshard_mapping");
            routingService.resetToDefault();
            shardResolver.updateMapping(routingService.defaultMapping());
            log.info("DBMaintenanceService: reshard mapping reset to default at startup");
        } catch (Exception e) {
            log.warn("DBMaintenanceService: resetMappingToDefaultOnStartup failed: {}", e.getMessage());
        }
        startupMappingReset = true;
    }

    private void repopulateAccounts() {
        Map<Long, String> mapping = new HashMap<>();
        reshardMappingRepository.findAll().forEach(m -> mapping.put(m.getAccountId(), m.getToShard()));

        ShardResolver.Shard selfShard = shardResolver.shardForNode(nodeState.getSelfNodeId());
        if (selfShard == null) selfShard = ShardResolver.Shard.C1;

        java.util.ArrayList<Object[]> batch = new java.util.ArrayList<>();
        for (long id = 1; id <= 9000; id++) {
            String shardName = mapping.getOrDefault(id, defaultShard(id));
            ShardResolver.Shard targetShard = shardResolver.shardFromName(shardName);
            if (targetShard == null) targetShard = shardResolver.shardFromName(defaultShard(id));
            if (targetShard == null) targetShard = ShardResolver.Shard.C1;

            if (targetShard == selfShard) {
                batch.add(new Object[]{id, String.valueOf(id), (long) benchmarkResetBalance});
            }
        }

        if (batch.isEmpty()) {
            log.info("DBMaintenanceService: repopulateAccounts skipped; no rows match self shard {}", selfShard);
            return;
        }

        try {
            jdbcTemplate.batchUpdate(
                    "INSERT INTO customer_account (id, name, balance) VALUES (?,?,?)",
                    batch);
        } catch (Exception e) {
            log.warn("DBMaintenanceService: batch insert into customer_account failed: {}", e.getMessage());
        }
    }

    private void truncateStrict(String table) {
        if (!tableExists(table)) {
            log.info("DBMaintenanceService: table {} not found; skipping truncate", table);
            return;
        }
        try {
            jdbcTemplate.execute("TRUNCATE TABLE `" + table + "`");
        } catch (Exception e) {
            log.warn("DBMaintenanceService: truncate {} failed: {}", table, e.getMessage());
        }
    }

    private boolean tableExists(String table) {
        try {
            Integer cnt = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = ?",
                    Integer.class, table);
            return cnt != null && cnt > 0;
        } catch (Exception e) {
            log.warn("DBMaintenanceService: existence check failed for {}: {}", table, e.getMessage());
            return false;
        }
    }

    private void ensureColumnExists(String table, String column, String ddlType) {
        try {
            Integer cnt = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = ? AND column_name = ?",
                    Integer.class, table, column);
            if (cnt != null && cnt > 0) return;
            jdbcTemplate.execute("ALTER TABLE " + table + " ADD COLUMN " + column + " " + ddlType);
            log.info("DBMaintenanceService: added column {} to {}", column, table);
        } catch (Exception e) {
            log.warn("DBMaintenanceService: ensureColumnExists failed for {}.{}: {}", table, column, e.getMessage());
        }
    }

    private void ensureUniqueIndex(String table, String indexName, String column) {
        try {
            Integer cnt = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema = DATABASE() AND table_name = ? AND index_name = ?",
                    Integer.class, table, indexName);
            if (cnt != null && cnt > 0) return;
            jdbcTemplate.execute("ALTER TABLE " + table + " ADD UNIQUE KEY " + indexName + " (" + column + ")");
            log.info("DBMaintenanceService: added unique index {} on {}({})", indexName, table, column);
        } catch (Exception e) {
            log.warn("DBMaintenanceService: ensureUniqueIndex failed for {} on {}: {}", indexName, table, e.getMessage());
        }
    }

    private void createTransactionBlockTableIfNeeded() {
        try {
            Integer cnt = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = 'transaction_block'",
                    Integer.class);
            if (cnt != null && cnt > 0) return;
            jdbcTemplate.execute(
                    "CREATE TABLE IF NOT EXISTS transaction_block (" +
                            "id BIGINT NOT NULL AUTO_INCREMENT," +
                            "sequence BIGINT NOT NULL," +
                            "client_id VARCHAR(128) NOT NULL," +
                            "client_ts_millis BIGINT NOT NULL," +
                            "ballot BIGINT," +
                            "amount_cents BIGINT," +
                            "from_account_id VARCHAR(64)," +
                            "to_account_id VARCHAR(64)," +
                            "phase VARCHAR(16)," +
                            "shard VARCHAR(16)," +
                            "committed_at DATETIME(6) NULL," +
                            "executed_at DATETIME(6) NULL," +
                            "version BIGINT," +
                            "PRIMARY KEY (id)" +
                            ") ENGINE=InnoDB;");
            log.info("DBMaintenanceService: created transaction_block table");
        } catch (Exception e) {
            log.warn("DBMaintenanceService: createTransactionBlockTableIfNeeded failed: {}", e.getMessage());
        }
    }

    private void createWriteAheadLogTableIfNeeded() {
        try {
            Integer cnt = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = 'write_ahead_log'",
                    Integer.class);
            if (cnt != null && cnt > 0) return;
            jdbcTemplate.execute(
                    "CREATE TABLE IF NOT EXISTS write_ahead_log (" +
                            "id BIGINT NOT NULL AUTO_INCREMENT," +
                            "sequence BIGINT," +
                            "client_id VARCHAR(128)," +
                            "client_ts_millis BIGINT," +
                            "from_account_id VARCHAR(64)," +
                            "to_account_id VARCHAR(64)," +
                            "prev_from_balance BIGINT," +
                            "prev_to_balance BIGINT," +
                            "phase VARCHAR(16)," +
                            "created_at DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6)," +
                            "PRIMARY KEY (id)" +
                            ") ENGINE=InnoDB;");
            log.info("DBMaintenanceService: created write_ahead_log table");
        } catch (Exception e) {
            log.warn("DBMaintenanceService: createWriteAheadLogTableIfNeeded failed: {}", e.getMessage());
        }
    }

    private void createReplicaLogTableIfNeeded() {
        try {
            Integer cnt = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = 'replica_log'",
                    Integer.class);
            if (cnt != null && cnt > 0) return;
            jdbcTemplate.execute(
                    "CREATE TABLE IF NOT EXISTS replica_log (" +
                            "id BIGINT NOT NULL AUTO_INCREMENT," +
                            "sequence BIGINT," +
                            "entry TEXT," +
                            "created_at DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6)," +
                            "PRIMARY KEY (id)" +
                            ") ENGINE=InnoDB;");
            log.info("DBMaintenanceService: created replica_log table");
        } catch (Exception e) {
            log.warn("DBMaintenanceService: createReplicaLogTableIfNeeded failed: {}", e.getMessage());
        }
    }

    private void createCheckpointTableIfNeeded() {
        try {
            Integer cnt = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = 'checkpoint_table'",
                    Integer.class);
            if (cnt != null && cnt > 0) return;
            jdbcTemplate.execute(
                    "CREATE TABLE IF NOT EXISTS checkpoint_table (" +
                            "id BIGINT NOT NULL AUTO_INCREMENT," +
                            "sequence BIGINT," +
                            "snapshot LONGBLOB," +
                            "created_at DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6)," +
                            "PRIMARY KEY (id)" +
                            ") ENGINE=InnoDB;");
            log.info("DBMaintenanceService: created checkpoint_table");
        } catch (Exception e) {
            log.warn("DBMaintenanceService: createCheckpointTableIfNeeded failed: {}", e.getMessage());
        }
    }

    private void createReshardMappingTableIfNeeded() {
        try {
            Integer cnt = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = 'reshard_mapping'",
                    Integer.class);
            if (cnt != null && cnt > 0) return;
            jdbcTemplate.execute(
                    "CREATE TABLE IF NOT EXISTS reshard_mapping (" +
                            "account_id BIGINT NOT NULL," +
                            "from_shard VARCHAR(32)," +
                            "to_shard VARCHAR(32)," +
                            "PRIMARY KEY (account_id)" +
                            ") ENGINE=InnoDB;");
            log.info("DBMaintenanceService: created reshard_mapping table");
        } catch (Exception e) {
            log.warn("DBMaintenanceService: createReshardMappingTableIfNeeded failed: {}", e.getMessage());
        }
    }

    private void createCustomerAccountTableIfNeeded() {
        try {
            Integer cnt = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = 'customer_account'",
                    Integer.class);
            if (cnt != null && cnt > 0) return;
            jdbcTemplate.execute(
                    "CREATE TABLE IF NOT EXISTS customer_account (" +
                            "id BIGINT NOT NULL," +
                            "name VARCHAR(128) NOT NULL," +
                            "balance BIGINT NOT NULL," +
                            "PRIMARY KEY (id)," +
                            "UNIQUE KEY uk_name (name)" +
                            ") ENGINE=InnoDB;");
            log.info("DBMaintenanceService: created customer_account table");
        } catch (Exception e) {
            log.warn("DBMaintenanceService: createCustomerAccountTableIfNeeded failed: {}", e.getMessage());
        }
    }

    @Transactional
    public void moveAccount(long recordId, String fromShard, String toShard) {
        String srcSchema = schemaForShard(fromShard);
        String dstSchema = schemaForShard(toShard);

        if (srcSchema == null || dstSchema == null) {
            throw new IllegalArgumentException("Unknown shard(s): from=" + fromShard + " to=" + toShard);
        }

        Map<String, Object> row;
        try {
            row = jdbcTemplate.queryForMap(
                    "SELECT id, name, balance FROM " + srcSchema + ".customer_account WHERE id = ?", recordId);
        } catch (DataAccessException ex) {
            throw new IllegalStateException("Source account id=" + recordId + " not found in shard " + fromShard, ex);
        }

        try {
            int inserted = jdbcTemplate.update(
                    "INSERT INTO " + dstSchema + ".customer_account (id, name, balance) VALUES (?,?,?)",
                    row.get("id"), row.get("name"), row.get("balance"));
            if (inserted != 1) {
                throw new IllegalStateException("Insert affected " + inserted + " rows for id=" + recordId + " into shard " + toShard);
            }
        } catch (DataIntegrityViolationException dup) {
            throw dup;
        }

        int deleted = jdbcTemplate.update(
                "DELETE FROM " + srcSchema + ".customer_account WHERE id = ?", recordId);
        if (deleted != 1) {
            throw new IllegalStateException("Failed to delete source account id=" + recordId + " from shard " + fromShard);
        }

        log.info("[RESHARD] MOVED recordId={} from={} to={}", recordId, fromShard, toShard);
    }

    private String schemaForShard(String shard) {
        if (shard == null) return null;
        return switch (shard.toLowerCase()) {
            case "c1", "cluster1", "shard1" -> "paxos_node_9091";
            case "c2", "cluster2", "shard2" -> "paxos_node_9094";
            case "c3", "cluster3", "shard3" -> "paxos_node_9097";
            default -> null;
        };
    }

    private String defaultShard(long id) {
        if (id >= 1 && id <= 3000) return "c1";
        if (id >= 3001 && id <= 6000) return "c2";
        if (id >= 6001 && id <= 9000) return "c3";
        return "c1";
    }
}
