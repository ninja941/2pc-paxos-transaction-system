package com.distributedsystems.paxos.csvStimulatorService;

import com.distributedsystems.paxos.apiGateway.ClientRouter;
import com.distributedsystems.paxos.apiGateway.dto.BalanceResponse;
import com.distributedsystems.paxos.apiGateway.dto.ClientTransactionResponse;
import com.distributedsystems.paxos.service.TransferOp;
import com.distributedsystems.paxos.service.PerformanceTracker;
import java.io.FileReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.io.BufferedReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Scanner;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

@Profile(value={"client"})
@Service
public class CSVScenarioClientRunner {
    private static final java.util.Scanner PROMPT_SCANNER = new java.util.Scanner(System.in);
    private static final Logger log = LoggerFactory.getLogger(CSVScenarioClientRunner.class);
    private static final long RETRY_BACKOFF_MS = 2000L;
    private static final long FAIL_WAIT_MS = 600L;
    private static final int FAIL_MISS_THRESHOLD = 5;
    private static final long ELECTION_GRACE_MS = 3000L;
    private static final long READ_STAGGER_MS = 60L;
    private final ClientRouter client;
    private final ConcurrentHashMap<String, CSVContext> clientContexts = new ConcurrentHashMap();
    private final CopyOnWriteArrayList<TransferOp> lastSetOps = new CopyOnWriteArrayList();
    private final CopyOnWriteArrayList<TransferOp> pendingSkips = new CopyOnWriteArrayList();
    private final int clusterSize;
    private final PerformanceTracker perf;
    private final ExecutorService retryPool = Executors.newCachedThreadPool(new ThreadFactory(){

        public Thread newThread(Runnable r) {
            Thread t = new Thread(r, "csv-client-retry");
            t.setDaemon(true);
            return t;
        }
    });
    private final AtomicBoolean stopRequested = new AtomicBoolean(false);
    private final AtomicLong setGeneration = new AtomicLong(0);

    public CSVScenarioClientRunner(ClientRouter client, PerformanceTracker perf, @Value(value="${paxos.client.clusterSize:7}") int clusterSize) {
        this.client = client;
        this.perf = perf;
        this.clusterSize = clusterSize;
        this.startStopListener();
    }

    /*
     * Enabled aggressive block sorting
     * Enabled unnecessary exception pruning
     * Enabled aggressive exception aggregation
     */
    public String run(String csvPath, int numClients) {
        String self = "csv-client";
        log.info("[{}] Running CSV scenario from {} with {} clients", new Object[]{"csv-client", csvPath, numClients});
        try (Reader in = this.resolveCsvReader(csvPath);){
            if (in == null) {
                String string2 = "Error: CSV file not found \u2192 " + csvPath;
                return string2;
            }
            CSVParser records = CSVFormat.DEFAULT.withFirstRecordAsHeader().withIgnoreHeaderCase().withTrim(true).withAllowMissingColumnNames().parse(in);
            List<SetSpec> sets = this.parseSets((Iterable<CSVRecord>)records);
            ArrayList<String> clientIds = new ArrayList<String>();
            for (int i = 1; i <= numClients; ++i) {
                clientIds.add("client-" + i);
            }
            AtomicLong tsGen = new AtomicLong(System.currentTimeMillis());
            int setIdx = 0;
            for (SetSpec set : sets) {
                long setGen = this.setGeneration.incrementAndGet();
                int fSetIdx = ++setIdx;
                String fSetLabel = set.label();
                this.lastSetOps.clear();
                this.pendingSkips.clear();
                this.stopRequested.set(false);
                try {
                    this.client.broadcastResetDb();
                    log.info("DB reset for SET {} completed", (Object)fSetIdx);
                }
                catch (Exception e) {
                    log.warn("[{}] broadcastResetDb failed: {}", (Object)"csv-client", (Object)e.toString());
                }
                this.waitForEnter("Ready to execute SET " + fSetIdx + " (Set Number: " + String.valueOf(fSetLabel.isBlank() ? Integer.valueOf(fSetIdx) : fSetLabel) + ")\nLive Nodes: " + String.valueOf(set.liveNodes) + "\nTransactions: " + String.valueOf(set.txTokens) + "\nPress ENTER to start this set.");
                this.flushClusterState();
                LinkedHashSet<String> liveSet = new LinkedHashSet<String>(set.liveNodes);
                this.client.overrideLive(liveSet);
                if (liveSet.isEmpty()) {
                    log.warn("[{}] Set {} has no live nodes \u2192 skipping.", (Object)"csv-client", (Object)setIdx);
                    continue;
                }
                this.client.broadcastCsvLiveOverride(liveSet);
                this.client.broadcastPauseExcept(liveSet);
                this.client.broadcastClearLeader(liveSet);
                this.client.broadcastResume(liveSet);
                // Reset perf metrics for this set to report per-set stats only.
                this.perf.reset();
                ArrayList<String> tokens = new ArrayList<String>(set.txTokens);
                int quorum = this.clusterSize / 2 + 1;
                if (liveSet.size() < quorum) {
                    log.warn("[{}] Skipping SET {} \u2014 insufficient live nodes for quorum (live={} < quorum={}). Dropping {} tx(s).", new Object[]{"csv-client", setIdx, liveSet.size(), quorum, tokens.size()});
                    continue;
                }
                CSVScenarioClientRunner.sleepQuietly(800L);
                log.info("[{}] Leader ready for SET {}", (Object)"csv-client", (Object)setIdx);
                CSVScenarioClientRunner.sleepQuietly(300L);
                if (!tokens.isEmpty()) {
                    List<String> failed = this.runTokens(tokens, clientIds, tsGen, liveSet, numClients, setGen);
                    if (!failed.isEmpty()) {
                        log.warn("[{}] SET {} had {} aborted/failed TXs.", new Object[]{"csv-client", setIdx, failed.size()});
                    }
                    if (!this.pendingSkips.isEmpty()) {
                        log.warn("[{}] SET {} completed with {} pending SKIP txs (will retry if not stopped).", new Object[]{"csv-client", setIdx, this.pendingSkips.size()});
                    }
                } else {
                    log.warn("[{}] No transactions in SET {} \u2192 continuing.", (Object)"csv-client", (Object)setIdx);
                }
                // Stop any in-flight async retries from this set.
                this.setGeneration.incrementAndGet();
                this.client.broadcastPauseExcept(Set.of());
                this.client.clearLiveOverride();
                CSVScenarioClientRunner.sleepQuietly(250L);
                log.info("[{}] === Completed SET {} ===", (Object)"csv-client", (Object)setIdx);
                this.waitForEnter("SET " + fSetIdx + " completed.\nInspect DBs/logs now.\nPress ENTER to proceed to next set.");
            }
            this.client.broadcastCsvClearOverride();
            String string = "CSV client scenario completed successfully.";
            return string;
        }
        catch (Exception e) {
            log.error("[{}] Concurrent CSV error: {}", new Object[]{"csv-client", e.toString(), e});
            return "Error running scenario: " + e.getMessage();
        }
    }

    private List<String> runTokens(List<String> tokens, List<String> clientIds, AtomicLong tsGen, Set<String> currentLive, int numThreads, long setGen) throws InterruptedException {
        ArrayList<String> failedTxs = new ArrayList<String>();
        ArrayList<CSVOp> batch = new ArrayList<CSVOp>();
        int rr = 0;
        block5: for (String token : tokens) {
            if (this.stopRequested.get()) {
                log.warn("[{}] Stop requested; skipping remaining operations in set.", (Object)"csv-client");
                break;
            }
            CSVOp op = this.parseOp(token);
            switch (op.type.ordinal()) {
                case 2: {
                    rr = this.flushBatch(batch, clientIds, rr, failedTxs, setGen);
                    String target = op.targetNode;
                    if (target == null) continue block5;
                    currentLive.remove(target);
                    this.client.pauseNode(target);
                    this.client.broadcastPauseExcept(currentLive);
                    this.client.broadcastCsvRemoveNode(target);
                    log.info("[{}] Applied FAIL for {} \u2192 live set {}", new Object[]{"csv-client", target, currentLive});
                    this.client.overrideLive(currentLive);
                    this.waitAfterFail();
                    break;
                }
                case 3: {
                    rr = this.flushBatch(batch, clientIds, rr, failedTxs, setGen);
                    String target = op.targetNode;
                    if (target == null) continue block5;
                    currentLive.add(target);
                    this.client.broadcastCsvAddNode(target);
                    this.client.resumeNode(target);
                    this.client.recoverNode(target);
                    log.info("[{}] Applied RECOVER for {} \u2192 live set {}", new Object[]{"csv-client", target, currentLive});
                    this.client.overrideLive(currentLive);
                    this.waitAfterFail();
                    break;
                }
                case 0: 
                case 1: {
                    batch.add(op);
                }
            }
        }
        this.flushBatch(batch, clientIds, rr, failedTxs, setGen);
        return failedTxs;
    }

    private int flushBatch(List<CSVOp> batch, List<String> clientIds, int rr, List<String> failedTxs, long setGen) throws InterruptedException {
        if (batch.isEmpty()) {
            return rr;
        }
        ExecutorService pool = Executors.newFixedThreadPool(10);
        List<Runnable> txTasks = new ArrayList<>();
        List<Runnable> readTasks = new ArrayList<>();
        for (CSVOp op : batch) {
            switch (op.type.ordinal()) {
                case 1 -> readTasks.add(() -> {
                    try {
                        BalanceResponse resp = this.client.balanceWithRetry(op.account, 3);
                        log.info

                                ("[{}] READ {} -> bal={} (leader={})", new Object[]{"csv-client", op.account, resp.getBalance(), resp.getLeaderId()});
                    } catch (Exception e) {
                        log.warn("[{}] READ {} failed: {}", new Object[]{"csv-client", op.account, e.toString()});
                        failedTxs.add(op.raw);
                    }
                });
                case 0 -> {
                    int clientIdx = rr % clientIds.size();
                    String clientId = clientIds.get(clientIdx);
                    ++rr;
                    CSVContext ctx = this.clientContexts.computeIfAbsent(clientId, CSVContext::new);
                    long clientTs = ctx.nextTs();
                    this.lastSetOps.add(new TransferOp(op.from, op.to, op.amount));
                    txTasks.add(() -> {
                        if (this.stopRequested.get()) {
                            log.warn("[{}] Stop requested; skipping TX {}", (Object)"csv-client", (Object)op.raw);
                            return;
                        }
                        final int maxTxRetries = 5; // allow a few inline retries for transient lock/timeout
                        try {
                            ClientTransactionResponse r = this.client.submitWithRetry(op.from, op.to, op.amount, clientId, clientTs, maxTxRetries);
                            if (r.issuccess()) {
                                log.info("[{}] TX {} -> {} amt={} succeeded (leader={})", new Object[]{"csv-client", op.from, op.to, op.amount, r.getLeaderId()});
                                return;
                            }
                            String lower = r.getMessage() == null ? "" : r.getMessage().toLowerCase();
                            boolean isSkip = lower.contains("skip");
                            boolean noQuorum = lower.contains("no_quorum");
                            boolean lockBusy = lower.contains("lock_busy");
                            if (isSkip || noQuorum) {
                                log.info("[{}] TX {} returned {} in this set; will be retried later by the client.", new Object[]{"csv-client", op.raw, noQuorum ? "NO_QUORUM" : "SKIP"});
                                this.pendingSkips.add(new TransferOp(op.from, op.to, op.amount));
                                this.enqueueRetry(op, clientId, clientTs, setGen);
                                return;
                            }
                            if (lockBusy) {
                                log.info("[{}] TX {} got LOCK_BUSY; scheduling async retry and continuing set.", new Object[]{"csv-client", op.raw});
                                this.enqueueRetry(op, clientId, clientTs, setGen);
                                return;
                            }
                            failedTxs.add(op.raw);
                            log.warn("[{}] TX {} failed/aborted msg={}", new Object[]{"csv-client", op.raw, r.getMessage()});
                        } catch (Exception e) {
                            failedTxs.add(op.raw);
                            log.warn("[{}] TX {} exception: {}", new Object[]{"csv-client", op.raw, e.toString()});
                        }
                    });
                }
                default -> { }
            }
        }

        List<Future<?>> futures = new ArrayList<>();
        for (Runnable r : txTasks) futures.add(pool.submit(r));
        if (!txTasks.isEmpty() && !readTasks.isEmpty()) {
            try { Thread.sleep(READ_STAGGER_MS); } catch (InterruptedException ie) { Thread.currentThread().interrupt(); throw ie; }
        }
        for (Runnable r : readTasks) futures.add(pool.submit(r));

        for (Future<?> future : futures) {
            try {
                future.get(60L, TimeUnit.SECONDS);
            }
            catch (ExecutionException | TimeoutException e) {
                log.warn("[{}] Future wait failed: {}", (Object)"csv-client", (Object)e.toString());
                failedTxs.add("future-failed");
            }
            catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                pool.shutdownNow();
                throw ie;
            }
        }
        pool.shutdown();
        pool.awaitTermination(30L, TimeUnit.SECONDS);
        batch.clear();
        return rr;
    }

    private void waitFutures(List<Future<?>> futures) {
        for (Future<?> f : futures) {
            try {
                f.get(60L, TimeUnit.SECONDS);
            }
            catch (InterruptedException | ExecutionException | TimeoutException e) {
                log.warn("[{}] Future wait failed: {}", (Object)"csv-client", (Object)e.toString());
                Thread.currentThread().interrupt();
                break;
            }
        }
        futures.clear();
    }

    private CSVOp parseOp(String token) {
        String trimmed;
        String string = trimmed = token == null ? "" : token.trim();
        if (trimmed.isEmpty()) {
            return new CSVOp(OpType.TX, null, null, 0L, null, null, token);
        }
        if (CSVScenarioClientRunner.isFailToken(trimmed)) {
            String target = this.toGrpc(trimmed);
            return new CSVOp(OpType.FAIL, null, null, null, null, target, token);
        }
        if (CSVScenarioClientRunner.isRecoverToken(trimmed)) {
            String target = this.toGrpc(trimmed);
            return new CSVOp(OpType.RECOVER, null, null, null, null, target, token);
        }
        String cleaned = trimmed.replace("(", "").replace(")", "");
        String[] parts = cleaned.split(",");
        if (parts.length == 1) {
            String acct = parts[0].trim();
            return new CSVOp(OpType.READ, null, null, null, acct, null, token);
        }
        if (parts.length == 3) {
            String from = parts[0].trim();
            String to = parts[1].trim();
            long amt = Long.parseLong(parts[2].trim());
            return new CSVOp(OpType.TX, from, to, amt, null, null, token);
        }
        return new CSVOp(OpType.TX, null, null, 0L, null, null, token);
    }

    private void pauseLogsDuringPrompt(Runnable promptAction) {
        try {
            System.err.flush();
            promptAction.run();
        }
        catch (Exception e) {
            log.error("Prompt display error: {}", (Object)e.toString());
        }
    }

    private void waitAfterFail() {
        long sleepMs = 6000L;
        CSVScenarioClientRunner.sleepQuietly(sleepMs);
    }

    private void waitForEnter(String message) {
        try {
            System.err.println(message);
            PROMPT_SCANNER.nextLine();
        }
        catch (Exception e) {
            log.warn("[{}] User prompt skipped (non-interactive env).", (Object)"csv-client");
        }
    }

    private List<SetSpec> parseSets(Iterable<CSVRecord> records) {
        ArrayList<SetSpec> out = new ArrayList<SetSpec>();
        String currentLabel = null;
        Set<String> currentLive = new LinkedHashSet<String>();
        ArrayList<String> currentTxs = new ArrayList<String>();
        for (CSVRecord r : records) {
            String setNum = CSVScenarioClientRunner.safe(r, "Set Number");
            String txCell = CSVScenarioClientRunner.safe(r, "Transactions");
            String liveCell = CSVScenarioClientRunner.safe(r, "Live Nodes");
            if (!setNum.isBlank()) {
                if (currentLabel != null) {
                    out.add(new SetSpec(currentLabel, new ArrayList<String>(currentTxs), new LinkedHashSet<String>(currentLive)));
                }
                currentLabel = setNum;
                currentTxs.clear();
                currentLive = liveCell.isBlank() ? new LinkedHashSet<String>() : this.parseLiveNodes(liveCell);
            } else {
                if (!liveCell.isBlank()) {
                    currentLive = this.parseLiveNodes(liveCell);
                }
                if (currentLabel == null) {
                    currentLabel = "1";
                }
            }
            currentTxs.addAll(CSVScenarioClientRunner.tokenize(txCell));
        }
        if (currentLabel != null) {
            out.add(new SetSpec(currentLabel, new ArrayList<String>(currentTxs), new LinkedHashSet<String>(currentLive)));
        }
        return out;
    }

    private static List<String> tokenize(String txList) {
        ArrayList<String> out = new ArrayList<String>();
        if (txList == null || txList.isBlank()) {
            return out;
        }
        String cleaned = txList.replace("\"", "");
        Matcher m = Pattern.compile("(\\([^)]*\\))|(F\\([^)]*\\))|(R\\([^)]*\\))").matcher(cleaned);
        while (m.find()) {
            String tok = m.group().trim();
            if (tok.isEmpty()) continue;
            out.add(tok);
        }
        if (out.isEmpty() && !cleaned.isBlank()) {
            out.add(cleaned.trim());
        }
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
        String t;
        String body = token.trim();
        body = body.substring(2, body.length() - 1).trim();
        return switch (t = body.toLowerCase()) {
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
            log.info("[{}] Flushing cluster state", (Object)"csv-client");
            this.client.broadcastFlush();
            this.client.broadcastPauseExcept(Set.of());
        }
        catch (Exception e) {
            log.error("[{}] Cluster flush request failed: {}", (Object)"csv-client", (Object)e.toString());
        }
    }

    private Reader resolveCsvReader(String path) {
        try {
            if (path.startsWith("classpath:")) {
                InputStream s = this.getClass().getClassLoader().getResourceAsStream(path.replace("classpath:", "").trim());
                return s == null ? null : new InputStreamReader(s, StandardCharsets.UTF_8);
            }
            return new FileReader(path, StandardCharsets.UTF_8);
        }
        catch (IOException e) {
            return null;
        }
    }

    private Set<String> parseLiveNodes(String liveNodesStr) {
        LinkedHashSet<String> out = new LinkedHashSet<String>();
        if (liveNodesStr == null || liveNodesStr.isBlank()) {
            return out;
        }
        String body = liveNodesStr.replace("[", "").replace("]", "").replace("\"", "").trim();
        if (body.isEmpty()) {
            return out;
        }
        for (String n : body.split(",")) {
            String t = n.trim().toLowerCase();
            if (t.isEmpty()) continue;
            out.add("localhost:" + (switch (t) {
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
            }));
        }
        return out;
    }

    private static void sleepQuietly(long ms) {
        try {
            Thread.sleep(ms);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static String safe(CSVRecord r, String key) {
        try {
            return Optional.ofNullable(r.get(key)).orElse("").trim();
        }
        catch (IllegalArgumentException e) {
            return "";
        }
    }

    public List<TransferOp> getLastSetOps() {
        return new ArrayList<TransferOp>(this.lastSetOps);
    }

    private void startStopListener() {
        Thread t = new Thread(() -> {
            try (BufferedReader br = new BufferedReader(new InputStreamReader(System.in))) {
                String line;
                while ((line = br.readLine()) != null) {
                    if ("stop".equalsIgnoreCase(line.trim())) {
                        this.stopRequested.set(true);
                        log.warn("[{}] Stop requested by user. Current SET will halt and pending retries will cease scheduling new attempts.", (Object)"csv-client");
                    }
                }
            } catch (IOException ignored) {
                // ignore
            }
        }, "csv-client-stop-listener");
        t.setDaemon(true);
        t.start();
    }

    private void enqueueRetry(CSVOp op, String clientId, long clientTs, long setGen) {
        if (this.stopRequested.get()) {
            log.warn("[{}] Stop requested; not scheduling retry for TX {}", (Object)"csv-client", (Object)op.raw);
            return;
        }
        this.retryPool.submit(() -> {
            long backoff = RETRY_BACKOFF_MS;
            int attempt = 1;
            while (!this.stopRequested.get() && this.setGeneration.get() == setGen) {
                try {
                    ClientTransactionResponse r = this.client.submitWithRetry(op.from, op.to, op.amount, clientId, clientTs, 5);
                    if (r.issuccess()) {
                        log.info("[{}] async-retry TX {} -> {} amt={} succeeded (attempt {})", new Object[]{"csv-client", op.from, op.to, op.amount, attempt});
                        this.pendingSkips.removeIf(t -> t.getFrom().equals(op.from) && t.getTo().equals(op.to) && t.getAmount() == op.amount);
                        return;
                    }
                    String msg = r.getMessage() == null ? "" : r.getMessage().toLowerCase();
                    boolean retryable = msg.contains("skip") || msg.contains("no_quorum");
                    if (!retryable) {
                        log.warn("[{}] async-retry TX {} aborted msg={}", new Object[]{"csv-client", op.raw, r.getMessage()});
                        this.pendingSkips.removeIf(t -> t.getFrom().equals(op.from) && t.getTo().equals(op.to) && t.getAmount() == op.amount);
                        return;
                    }
                } catch (Exception e) {
                    log.warn("[{}] async-retry TX {} attempt {} failed: {}", new Object[]{"csv-client", op.raw, attempt, e.toString()});
                }
                CSVScenarioClientRunner.sleepQuietly(Math.min(backoff, 5000L));
                backoff = Math.min(backoff * 2, 10000L);
                ++attempt;
            }
            log.warn("[{}] async-retry TX {} stopped due to user stop request", (Object)"csv-client", (Object)op.raw);
        });
    }

    private record SetSpec(String label, List<String> txTokens, Set<String> liveNodes) {
    }

    private record CSVOp(OpType type, String from, String to, Long amount, String account, String targetNode, String raw) {
    }

    private static enum OpType {
        TX,
        READ,
        FAIL,
        RECOVER;

    }

    private static class CSVContext {
        private final String clientId;
        private final AtomicLong seq = new AtomicLong();

        CSVContext(String clientId) {
            this.clientId = clientId;
        }

        long nextTs() {
            return this.seq.incrementAndGet();
        }

        String id() {
            return this.clientId;
        }
    }
}
