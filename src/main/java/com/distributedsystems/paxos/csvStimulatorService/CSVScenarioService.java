package com.distributedsystems.paxos.csvStimulatorService;

import com.distributedsystems.paxos.apiGateway.ClientRouter;
import com.distributedsystems.paxos.apiGateway.dto.ClientTransactionResponse;
import com.distributedsystems.paxos.state.NodeState;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

import java.io.FileReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;

@Service
@Profile("!client")
public class CSVScenarioService {

    private static final Logger log = LoggerFactory.getLogger(CSVScenarioService.class);

    private final NodeState ns;
    private final ClientRouter client;
    private static int clientCounter = 0;

    public CSVScenarioService(NodeState ns, ClientRouter client) {
        this.ns = ns;
        this.client = client;
    }

    private Reader resolveCsvReader(String csvPath) {
        try {
            if (csvPath.startsWith("classpath:")) {
                String resourceName = csvPath.replace("classpath:", "").trim();
                InputStream stream = getClass().getClassLoader().getResourceAsStream(resourceName);
                if (stream == null) {
                    log.error("Classpath resource not found: {}", resourceName);
                    return null;
                }
                log.info("Loading CSV from classpath: {}", resourceName);
                return new InputStreamReader(stream, StandardCharsets.UTF_8);
            } else {
                log.info("Loading CSV from file system: {}", csvPath);
                return new FileReader(csvPath, StandardCharsets.UTF_8);
            }
        } catch (IOException e) {
            log.error("Error loading CSV: {}", e.getMessage());
            return null;
        }
    }

    public String runCsvScenario(String csvPath) {
        String self = ns.getSelfNodeId();
        log.info("[{}] Running CSV scenario from {}", self, csvPath);

        try (Reader in = resolveCsvReader(csvPath)) {
            if (in == null) return "Error: file not found - " + csvPath;

            int retries = 10;
            while (ns.getLeaderId() == null && retries-- > 0) {
                log.warn("[{}] Waiting for initial leader election...", self);
                TimeUnit.SECONDS.sleep(1);
            }

            Iterable<CSVRecord> records = CSVFormat.DEFAULT
                    .withFirstRecordAsHeader()
                    .withIgnoreHeaderCase()
                    .withTrim(true)
                    .withAllowMissingColumnNames()
                    .parse(in);

            List<SetSpec> sets = parseSets(records);

            for (int idx = 0; idx < sets.size(); idx++) {
                SetSpec set = sets.get(idx);
                Set<String> live = new LinkedHashSet<>(set.liveNodes);

                ns.overrideLiveNodesForCsv(live);
                log.info("=== Running SET {} | LiveNodes={} ===", set.label(), live);

                for (String token : set.txTokens) {
                    if (token == null || token.isBlank()) continue;
                    String t = token.trim();

                    if (isFailToken(t)) {
                        String target = toGrpc(t);
                        if (target != null) {
                            live.remove(target);
                            ns.overrideLiveNodesForCsv(live);
                            log.info("[{}] Applied FAIL {} -> live {}", self, target, live);
                        }
                        continue;
                    }
                    if (isRecoverToken(t)) {
                        String target = toGrpc(t);
                        if (target != null) {
                            live.add(target);
                            ns.overrideLiveNodesForCsv(live);
                            log.info("[{}] Applied RECOVER {} -> live {}", self, target, live);
                        }
                        continue;
                    }

                    String normalized = t.replace("(", "").replace(")", "").trim();
                    if (normalized.isEmpty()) continue;

                    String[] parts = normalized.split(",");
                    if (parts.length == 1) {
                        String acct = parts[0].trim();
                        if (!acct.isEmpty()) {
                            var resp = client.balanceWithRetry(acct, 3);
                            log.info("[{}] READ-ONLY {} -> bal={} (leader={})",
                                    self, acct, resp.getBalance(), resp.getLeaderId());
                        }
                        continue;
                    }

                    if (parts.length != 3) {
                        log.warn("Invalid tx format (expect from,to,amount or (id)): {}", t);
                        continue;
                    }

                    String from = parts[0].trim();
                    String to   = parts[1].trim();
                    long amount;
                    try {
                        amount = Long.parseLong(parts[2].trim());
                    } catch (NumberFormatException nfe) {
                        log.warn("Invalid amount for tx {}: {}", t, nfe.getMessage());
                        continue;
                    }

                    String clientId = "client-" + ((clientCounter++ % 10) + 1);
                    long clientTs = System.currentTimeMillis();

                    ClientTransactionResponse reply = client.submitWithRetry(
                            from,
                            to,
                            amount,
                            clientId,
                            clientTs,
                            3
                    );

                    if (!reply.issuccess()) {
                        log.error("[{}] Transaction failed (client path): {} -> {} : {} (leaderHint={})",
                                self, from, to, amount, reply.getLeaderId());
                    }
                }

                ns.clearCsvLiveOverride();
                log.info("=== Completed SET {} of {} ===", idx + 1, sets.size());
            }

            return "CSV scenario completed successfully.";
        } catch (Exception e) {
            log.error("[{}] CSV scenario error: {}", ns.getSelfNodeId(), e.getMessage(), e);
            return "Error: " + e.getMessage();
        }
    }

    private record SetSpec(String label, List<String> txTokens, Set<String> liveNodes) {}

    private static List<SetSpec> parseSets(Iterable<CSVRecord> records) {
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
                if (currentLabel == null) {
                    currentLabel = "1";
                }
            }

            currentTxs.addAll(parseTokens(txCell));
        }

        if (currentLabel != null) {
            out.add(new SetSpec(currentLabel, new ArrayList<>(currentTxs), new LinkedHashSet<>(currentLive)));
        }
        return out;
    }

    private static List<String> parseTokens(String cell) {
        List<String> out = new ArrayList<>();
        if (cell == null || cell.isBlank()) return out;
        String cleaned = cell.replace("\"", "");
        var m = java.util.regex.Pattern
                .compile("(\\([^)]*\\))|(F\\([^)]*\\))|(R\\([^)]*\\))")
                .matcher(cleaned);
        while (m.find()) {
            String tok = m.group().trim();
            if (!tok.isEmpty()) out.add(tok);
        }
        if (out.isEmpty() && !cleaned.isBlank()) {
            out.add(cleaned.trim());
        }
        return out;
    }

    private static Set<String> parseLiveNodes(String liveNodes) {
        Set<String> out = new LinkedHashSet<>();
        if (liveNodes == null || liveNodes.isBlank()) return out;
        String body = liveNodes.replace("[", "").replace("]", "").replace("\"", "");
        for (String n : body.split(",")) {
            String t = n.trim();
            if (t.isEmpty()) continue;
            out.add("localhost:" + nodeToGrpcPort(t));
        }
        return out;
    }

    private static int nodeToGrpcPort(String nodeName) {
        return switch (nodeName.trim().toLowerCase()) {
            case "n1" -> 9091;
            case "n2" -> 9092;
            case "n3" -> 9093;
            case "n4" -> 9094;
            case "n5" -> 9095;
            case "n6" -> 9096;
            case "n7" -> 9097;
            case "n8" -> 9098;
            case "n9" -> 9099;
            default -> throw new IllegalArgumentException("Unknown node name: " + nodeName);
        };
    }

    private static boolean isFailToken(String token) {
        String t = token.trim().toLowerCase();
        return t.startsWith("f(") && t.endsWith(")");
    }

    private static boolean isRecoverToken(String token) {
        String t = token.trim().toLowerCase();
        return t.startsWith("r(") && t.endsWith(")");
    }

    private static String toGrpc(String token) {
        String body = token.trim();
        body = body.substring(2, body.length() - 1).trim(); // remove F(  ) or R( )
        return "localhost:" + nodeToGrpcPort(body);
    }

    private static String safe(CSVRecord r, String key) {
        try { return Optional.ofNullable(r.get(key)).orElse("").trim(); }
        catch (IllegalArgumentException e) { return ""; }
    }
}
