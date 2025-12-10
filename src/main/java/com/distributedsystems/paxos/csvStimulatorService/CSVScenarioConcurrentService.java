package com.distributedsystems.paxos.csvStimulatorService;

import com.distributedsystems.paxos.apiGateway.ClientRouter;
import com.distributedsystems.paxos.apiGateway.dto.ClientTransactionResponse;
import com.distributedsystems.paxos.state.NodeState;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

@Service
@org.springframework.context.annotation.Profile("!client")
public class CSVScenarioConcurrentService {
    private static final java.util.Scanner PROMPT_SCANNER = new java.util.Scanner(System.in);

    private static final Logger log = LoggerFactory.getLogger(CSVScenarioConcurrentService.class);
    private static final long RETRY_BACKOFF_MS = 2000;

    private final NodeState ns;
    private final ClientRouter client;
    private final com.distributedsystems.paxos.service.ShardResolver shardResolver;
    private final com.distributedsystems.paxos.service.DBMaintenanceService dbMaintenanceService;
    private final java.util.concurrent.ConcurrentHashMap<String, CSVContext> clientContexts = new java.util.concurrent.ConcurrentHashMap<>();
    private final java.util.concurrent.CopyOnWriteArrayList<com.distributedsystems.paxos.service.TransferOp> lastSetOps = new java.util.concurrent.CopyOnWriteArrayList<>();

    private static class CSVContext {
        private final String clientId;
        private final java.util.concurrent.atomic.AtomicLong seq = new java.util.concurrent.atomic.AtomicLong();
        CSVContext(String clientId) { this.clientId = clientId; }
        long nextTs() { return seq.incrementAndGet(); }
        String id() { return clientId; }
    }

    public CSVScenarioConcurrentService(NodeState ns, ClientRouter client, com.distributedsystems.paxos.service.ShardResolver shardResolver, com.distributedsystems.paxos.service.DBMaintenanceService dbMaintenanceService) {
        this.ns = ns;
        this.client = client;
        this.shardResolver = shardResolver;
        this.dbMaintenanceService = dbMaintenanceService;
    }

    public String runCsvScenarioConcurrent(String csvPath, int numClients) {
        final String self = ns.getSelfNodeId();
        log.info("[{}] Running CSV scenario concurrently from {} with {} clients", self, csvPath, numClients);

        try (Reader in = resolveCsvReader(csvPath)) {
            if (in == null) return "Error: CSV file not found → " + csvPath;

            Iterable<CSVRecord> records = CSVFormat.DEFAULT
                    .withFirstRecordAsHeader()
                    .withIgnoreHeaderCase()
                    .withTrim(true)
                    .withAllowMissingColumnNames()
                    .parse(in);

            List<SetSpec> sets = parseSets(records);
            List<String> clientIds = new ArrayList<>();
            for (int i = 1; i <= numClients; i++) clientIds.add("client-" + i);

            AtomicLong tsGen = new AtomicLong(System.nanoTime());

            int setIdx = 0;
            for (SetSpec set : sets) {
                setIdx++;
                final int fSetIdx = setIdx;
                final String fSetLabel = set.label();
                lastSetOps.clear();
                try {
                    client.broadcastClearDb();
                } catch (Exception e) {
                    log.warn("[{}] broadcastClearDb failed; clearing locally: {}", self, e.toString());
                    dbMaintenanceService.clearAllTables();
                }

                waitForEnter("Ready to execute SET " + fSetIdx + " (Set Number: " +
                        (fSetLabel.isBlank() ? fSetIdx : fSetLabel) + ")\nLive Nodes: " + set.liveNodes +
                        "\nTransactions: " + set.txTokens + "\nPress ENTER to start this set.");

                ns.pauseAllTimers();
                client.broadcastPauseExcept(Set.of());

                try {
                    flushClusterState();

                    Set<String> liveSet = new LinkedHashSet<>(set.liveNodes);
                    if (liveSet.isEmpty()) {
                        log.warn("[{}] Set {} has no live nodes → skipping.", self, setIdx);
                        continue;
                    }

                    ns.recoverAfterSet();
                    client.broadcastCsvLiveOverride(liveSet);
                    client.broadcastPauseExcept(liveSet);
                    client.broadcastClearLeader(liveSet);
                    client.broadcastResume(liveSet);

                    List<String> tokens = new ArrayList<>(set.txTokens);

                    int quorum = (ns.getFullMembership().size() / 2) + 1;
                    if (liveSet.size() < quorum) {
                        log.warn("[{}] Skipping SET {} — insufficient live nodes for quorum (live={} < quorum={}). Dropping {} tx(s).",
                                self, setIdx, liveSet.size(), quorum, tokens.size());
                        ns.pauseAllTimers();
                        log.info("[{}] === Deferred SET {} ===", self, setIdx);
                        continue;
                    }

                    sleepQuietly(800);
                    client.waitForLeaderInSet(liveSet, 20000);
                    log.info("[{}] Leader ready for SET {}", self, setIdx);
                    sleepQuietly(300);

                    if (!tokens.isEmpty()) {
                        runTokens(tokens, clientIds, tsGen, liveSet, numClients);
                    } else {
                        log.warn("[{}] No transactions in SET {} → continuing.", self, setIdx);
                    }

                    ns.pauseAllTimers();
                    client.broadcastPauseExcept(Set.of());
                    sleepQuietly(250);
                    log.info("[{}] === Completed SET {} ===", self, setIdx);
                    waitForEnter("SET " + fSetIdx + " completed.\nInspect DBs/logs now.\nPress ENTER to proceed to next set.");
                } finally {
                    // keep state intact for inspection until the next set's flush
                }
            }

            ns.pauseAllTimers();
            client.broadcastCsvClearOverride();
            ns.clearCsvLiveOverride();

            return "CSV concurrent scenario completed successfully.";
        } catch (Exception e) {
            log.error("[{}] Concurrent CSV error: {}", self, e.toString(), e);
            return "Error running scenario: " + e.getMessage();
        }
    }

    private List<String> runTokens(List<String> tokens,
                                   List<String> clientIds,
                                   AtomicLong tsGen,
                                   Set<String> currentLive,
                                   int numThreads) throws InterruptedException {
        List<String> failedTxs = java.util.Collections.synchronizedList(new ArrayList<>());
        int core = Math.max(32, numThreads);
        int max = Math.max(128, numThreads * 2);
        ExecutorService pool = new java.util.concurrent.ThreadPoolExecutor(
                core,
                max,
                60L, TimeUnit.SECONDS,
                new java.util.concurrent.LinkedBlockingQueue<>(10000),
                r -> {
                    Thread t = new Thread(r, "csv-concurrent");
                    t.setDaemon(true);
                    return t;
                });
        List<CSVOp> batch = new ArrayList<>();
        int rr = 0;

        for (String token : tokens) {
            CSVOp op = parseOp(token);
            switch (op.type) {
                case FAIL -> {
                    rr = flushBatch(batch, pool, clientIds, rr, failedTxs);
                    String target = op.targetNode;
                    if (target != null) {
                        if (!target.equals(ns.getSelfNodeId())) currentLive.remove(target);
                        client.pauseNode(target);
                        if (target.equals(ns.getSelfNodeId())) {
                            ns.removeLiveNodeOverride(target);
                            ns.clearLeader();
                            ns.pauseAllTimers();
                        }
                        client.broadcastPauseExcept(currentLive);
                        client.broadcastCsvRemoveNode(target);
                        log.info("[{}] Applied FAIL for {} → live set {}", ns.getSelfNodeId(), target, currentLive);
                    }
                }
                case RECOVER -> {
                    rr = flushBatch(batch, pool, clientIds, rr, failedTxs);
                    String target = op.targetNode;
                    if (target != null) {
                        currentLive.add(target);
                        client.broadcastCsvAddNode(target);
                        client.resumeNode(target);
                        if (target.equals(ns.getSelfNodeId())) {
                            ns.addLiveNodeOverride(target);
                            ns.clearLeader();
                            ns.resumeTimers();
                        }
                        log.info("[{}] Applied RECOVER for {} → live set {}", ns.getSelfNodeId(), target, currentLive);
                    }
                }
                case READ, TX -> batch.add(op);
            }
        }

        rr = flushBatch(batch, pool, clientIds, rr, failedTxs);
        pool.shutdown();
        if (!pool.awaitTermination(120, TimeUnit.SECONDS)) {
            log.warn("[{}] Executor did not terminate within timeout; forcing shutdown", ns.getSelfNodeId());
            pool.shutdownNow();
            pool.awaitTermination(15, TimeUnit.SECONDS);
        }

        return failedTxs;
    }

    private int flushBatch(List<CSVOp> batch,
                           ExecutorService pool,
                           List<String> clientIds,
                           int rr,
                           List<String> failedTxs) throws InterruptedException {
        if (batch.isEmpty()) return rr;
        List<Runnable> txTasks = new ArrayList<>();
        List<Runnable> readTasks = new ArrayList<>();
        for (CSVOp op : batch) {
            switch (op.type) {
                case READ -> readTasks.add(() -> {
                    try {
                        var resp = client.balanceWithRetry(op.account, 3);
                        log.info("[{}] READ {} -> bal={} (leader={})",
                                ns.getSelfNodeId(), op.account, resp.getBalance(), resp.getLeaderId());
                    } catch (Exception e) {
                        log.warn("[{}] READ {} failed: {}", ns.getSelfNodeId(), op.account, e.toString());
                        failedTxs.add(op.raw);
                    }
                });
                case TX -> {
                    final int clientIdx = rr % clientIds.size();
                    final String clientId = clientIds.get(clientIdx);
                    rr++;
                    CSVContext ctx = clientContexts.computeIfAbsent(clientId, CSVContext::new);
                    final long clientTs = ctx.nextTs(); // per-client strictly increasing
                    lastSetOps.add(new com.distributedsystems.paxos.service.TransferOp(op.from, op.to, op.amount));
                    txTasks.add(() -> {
                        boolean ok = false;
                        String lastMsg = null;
                        for (int attempt = 0; attempt < 3; attempt++) {
                            try {
                                ClientTransactionResponse r = client.submitWithRetry(op.from, op.to, op.amount, clientId, clientTs, 3);
                                if (r.issuccess()) {
                                    ok = true;
                                    break;
                                }
                                lastMsg = r.getMessage();
                                if (lastMsg != null && lastMsg.toLowerCase().contains("interrupted")) {
                                    log.warn("[{}] TX {} interrupted attempt {}/3; retrying", ns.getSelfNodeId(), op.raw, attempt + 1);
                                    continue;
                                }
                                break;
                            } catch (Exception e) {
                                lastMsg = e.toString();
                                log.warn("[{}] TX {} exception attempt {}/3: {}", ns.getSelfNodeId(), op.raw, attempt + 1, e.toString());
                            }
                            try { Thread.sleep(RETRY_BACKOFF_MS); } catch (InterruptedException ignored) { Thread.currentThread().interrupt(); }
                        }
                        if (!ok) {
                            failedTxs.add(op.raw);
                            log.warn("[{}] TX {} failed after retries msg={}", ns.getSelfNodeId(), op.raw, lastMsg);
                        }
                    });
                }
                default -> { }
            }
        }

        List<Future<?>> futures = new ArrayList<>();
        for (Runnable r : txTasks) futures.add(pool.submit(r));
        for (Runnable r : readTasks) futures.add(pool.submit(r));

        for (Future<?> f : futures) {
            try {
                f.get(60, TimeUnit.SECONDS);
            } catch (ExecutionException | TimeoutException e) {
                log.warn("[{}] Future wait failed: {}", ns.getSelfNodeId(), e.toString());
                failedTxs.add("future-failed");
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                throw ie;
            }
        }
        batch.clear();
        return rr;
    }
    private record CSVOp(OpType type,
                         com.distributedsystems.paxos.service.ShardResolver.Shard shard,
                         String from,
                         String to,
                         Long amount,
                         String account,
                         String targetNode,
                         String raw) {}

    private enum OpType { TX, READ, FAIL, RECOVER }

    private void waitFutures(List<Future<?>> futures) {
        for (Future<?> f : futures) {
            try {
                f.get(60, TimeUnit.SECONDS);
            } catch (ExecutionException | TimeoutException | InterruptedException e) {
                log.warn("[{}] Future wait failed: {}", ns.getSelfNodeId(), e.toString());
                Thread.currentThread().interrupt();
                break;
            }
        }
        futures.clear();
    }

    public List<com.distributedsystems.paxos.service.TransferOp> getLastSetOps() {
        return new ArrayList<>(lastSetOps);
    }

    private CSVOp parseOp(String token) {
        String trimmed = token == null ? "" : token.trim();
        if (trimmed.isEmpty()) return new CSVOp(OpType.TX, com.distributedsystems.paxos.service.ShardResolver.Shard.C1, null, null, 0L, null, null, token);

        if (isFailToken(trimmed)) {
            String target = toGrpc(trimmed);
            var shard = shardResolver.shardForNode(target);
            return new CSVOp(OpType.FAIL, shard, null, null, null, null, target, token);
        }
        if (isRecoverToken(trimmed)) {
            String target = toGrpc(trimmed);
            var shard = shardResolver.shardForNode(target);
            return new CSVOp(OpType.RECOVER, shard, null, null, null, null, target, token);
        }

        String cleaned = trimmed.replace("(", "").replace(")", "");
        String[] parts = cleaned.split(",");
        if (parts.length == 1) {
            String acct = parts[0].trim();
            var shard = shardResolver.shardForAccount(acct);
            return new CSVOp(OpType.READ, shard, null, null, null, acct, null, token);
        }
        if (parts.length == 3) {
            String from = parts[0].trim();
            String to = parts[1].trim();
            long amt = Long.parseLong(parts[2].trim());
            var shard = shardResolver.shardForAccount(from);
            return new CSVOp(OpType.TX, shard, from, to, amt, null, null, token);
        }
        return new CSVOp(OpType.TX, com.distributedsystems.paxos.service.ShardResolver.Shard.C1, null, null, 0L, null, null, token);
    }

    private void pauseLogsDuringPrompt(Runnable promptAction) {
        try {
            System.err.flush();
            promptAction.run();
        } catch (Exception e) {
            log.error("Prompt display error: {}", e.toString());
        }
    }

    private record SetSpec(String label, List<String> txTokens, Set<String> liveNodes) {}

    private List<SetSpec> parseSets(Iterable<CSVRecord> records) {
        List<SetSpec> out = new ArrayList<>();
        String currentLabel = null;
        Set<String> currentLive = new LinkedHashSet<>();
        List<String> currentTxs = new ArrayList<>();

        for (CSVRecord r : records) {
            String setNum = safe(r, "Set Number");
            String txCell = safe(r, "Transactions");
            String liveCell = safe(r, "Live Nodes");

            if (!setNum.isBlank()) {
                if (currentLabel != null) {
                    out.add(new SetSpec(currentLabel, new ArrayList<>(currentTxs), new LinkedHashSet<>(currentLive)));
                }
                currentLabel = setNum;
                currentTxs.clear();
                currentLive = liveCell.isBlank() ? new LinkedHashSet<>() : parseLiveNodes(liveCell);
            } else {
                if (!liveCell.isBlank()) currentLive = parseLiveNodes(liveCell);
                if (currentLabel == null) currentLabel = "1";
            }

            currentTxs.addAll(tokenize(txCell));
        }

        if (currentLabel != null) {
            out.add(new SetSpec(currentLabel, new ArrayList<>(currentTxs), new LinkedHashSet<>(currentLive)));
        }
        return out;
    }


    private static List<String> tokenize(String txList) {
        List<String> out = new ArrayList<>();
        if (txList == null || txList.isBlank()) return out;
        String cleaned = txList.replace("\"", "");
        // Match (a,b,c) or F(nX)/R(nX) regardless of extra commas/semicolons
        java.util.regex.Matcher m = java.util.regex.Pattern
                .compile("(\\([^)]*\\))|(F\\([^)]*\\))|(R\\([^)]*\\))")
                .matcher(cleaned);
        while (m.find()) {
            String tok = m.group().trim();
            if (!tok.isEmpty()) out.add(tok);
        }
        if (out.isEmpty() && !cleaned.isBlank()) out.add(cleaned.trim());
        return out;
    }

    private static boolean isFailToken(String token) {
        String t = token.trim().toLowerCase();
        return t.startsWith("f(") && t.endsWith(")");
    }

    private static boolean isRecoverToken(String token) {
        String t = token.trim().toLowerCase();
        return t.startsWith("r(") && t.endsWith(")");
    }

    private String toGrpc(String token) {
        String body = token.trim();
        body = body.substring(2, body.length() - 1).trim(); // remove F(  ) or R( )
        String t = body.toLowerCase();
        return switch (t) {
            case "n1" -> "localhost:9091";
            case "n2" -> "localhost:9092";
            case "n3" -> "localhost:9093";
            case "n4" -> "localhost:9094";
            case "n5" -> "localhost:9095";
            case "n6" -> "localhost:9096";
            case "n7" -> "localhost:9097";
            case "n8" -> "localhost:9098";
            case "n9" -> "localhost:9099";
            default -> null;
        };
    }

    private void flushClusterState() {
        try {
            log.info("[{}] Flushing cluster state", ns.getSelfNodeId());
            client.broadcastFlush();
            client.broadcastPauseExcept(Set.of());
            ns.pauseAllTimers();
        } catch (Exception e) {
            log.error("[{}] Cluster flush request failed: {}", ns.getSelfNodeId(), e.toString());
        }
    }

    private Reader resolveCsvReader(String path) {
        try {
            if (path.startsWith("classpath:")) {
                InputStream s = getClass().getClassLoader()
                        .getResourceAsStream(path.replace("classpath:", "").trim());
                return s == null ? null : new InputStreamReader(s, StandardCharsets.UTF_8);
            } else {
                return new FileReader(path, StandardCharsets.UTF_8);
            }
        } catch (IOException e) {
            return null;
        }
    }

    private Set<String> parseLiveNodes(String liveNodesStr) {
        Set<String> out = new LinkedHashSet<>();
        if (liveNodesStr == null || liveNodesStr.isBlank()) return out;
        String body = liveNodesStr.replace("[", "").replace("]", "").replace("\"", "").trim();
        if (body.isEmpty()) return out;
        for (String n : body.split(",")) {
            String t = n.trim().toLowerCase();
            if (t.isEmpty()) continue;
            out.add("localhost:" + switch (t) {
                case "n1" -> 9091;
                case "n2" -> 9092;
                case "n3" -> 9093;
                case "n4" -> 9094;
                case "n5" -> 9095;
                case "n6" -> 9096;
                case "n7" -> 9097;
                case "n8" -> 9098;
                case "n9" -> 9099;
                default -> throw new IllegalArgumentException("Unknown node: " + t);
            });
        }
        return out;
    }

    private static void sleepQuietly(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }

    private void waitForEnter(String msg) {
        try {
            System.err.println(msg);
            PROMPT_SCANNER.nextLine();
        } catch (Exception e) {
            log.warn("[{}] User prompt skipped (non-interactive env).", ns.getSelfNodeId());
        }
    }

    private static String safe(CSVRecord r, String key) {
        try { return Optional.ofNullable(r.get(key)).orElse("").trim(); }
        catch (IllegalArgumentException e) { return ""; }
    }
}
