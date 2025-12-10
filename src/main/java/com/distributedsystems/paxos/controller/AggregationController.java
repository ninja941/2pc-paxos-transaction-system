package com.distributedsystems.paxos.controller;

import com.distributedsystems.paxos.service.PerformanceTracker;
import com.distributedsystems.paxos.apiGateway.ClientRouter;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

import java.util.*;

@RestController
@Profile("!client")
@RequiredArgsConstructor
public class AggregationController {
    private static final Logger log = LoggerFactory.getLogger(AggregationController.class);

    private final ClientRouter clientRouter;
    private final PerformanceTracker perf;
    private final com.distributedsystems.paxos.service.ShardResolver shardResolver;
    private final com.distributedsystems.paxos.state.NodeState nodeState;
    private final ObjectMapper mapper = new ObjectMapper();

    @GetMapping("/api/printBalanceAll/{id}")
    public String printBalanceAll(@PathVariable("id") Long id) {
        var shard = shardResolver.shardForAccount(String.valueOf(id));
        // Use live nodes for that shard plus the shard's default peers, de-duped, so we always include all shard members.
        java.util.LinkedHashSet<String> eligible = new java.util.LinkedHashSet<>();
        nodeState.getLiveNodes().stream()
                .filter(n -> shardResolver.shardForNode(n) == shard)
                .forEach(eligible::add);
        shardResolver.defaultPeersFor(shard).forEach(eligible::add);

        List<String> parts = new ArrayList<>();
        for (String member : eligible) {
            try {
                String body = clientRouter.httpGet(clientRouter.httpBaseForGrpc(member) + "/api/printBalance/" + id);
                Map<String, Object> parsed = mapper.readValue(body, new TypeReference<>() {});
                Object bal = parsed.get("balance");
                if (bal == null) continue;
                parts.add(nodeLabel(member) + " : " + bal.toString());
            } catch (Exception e) {
                log.warn("printBalanceAll fetch failed for {}: {}", member, e.toString());
            }
        }
        return String.join(", ", parts);
    }

    @GetMapping("/api/printDBAll")
    public Map<String, List<Map<String, Object>>> printDbAll() {
        Map<String, List<Map<String, Object>>> out = new LinkedHashMap<>();
        for (String member : clientRouter.allMembers()) {
            try {
                String body = clientRouter.httpGet(clientRouter.httpBaseForGrpc(member) + "/api/printDBChanged");
                List<Map<String, Object>> parsed = mapper.readValue(body, new TypeReference<>() {});
                out.put(member, parsed);
            } catch (Exception e) {
                out.put(member, List.of(Map.of("error", e.getMessage())));
            }
        }
        return out;
    }

    @GetMapping("/api/printViewAll")
    public Map<String, String> printViewAll() {
        Map<String, String> out = new LinkedHashMap<>();
        for (String member : clientRouter.allMembers()) {
            try {
                String body = clientRouter.httpGet(clientRouter.httpBaseForGrpc(member) + "/api/view");
                out.put(member, body);
            } catch (Exception e) {
                out.put(member, "error: " + e.getMessage());
            }
        }
        return out;
    }

    @GetMapping("/api/performance")
    public Map<String, Object> performance() {
        PerformanceTracker.Snapshot s = perf.snapshot();
        return Map.of(
                "avgLatencyMs", s.avgLatencyMs(),
                "throughputPerSec", s.throughputPerSec()
        );
    }

    private String nodeLabel(String nodeId) {
        try {
            String[] p = nodeId.split(":");
            int port = Integer.parseInt(p[1]);
            return "n" + (port - 9090);
        } catch (Exception e) {
            return nodeId;
        }
    }

    @GetMapping("/api/printDBSummary")
    public List<String> printDbSummary() {
        // Fixed node order n1..n9
        List<String> allNodes = List.of(
                "localhost:9091","localhost:9092","localhost:9093",
                "localhost:9094","localhost:9095","localhost:9096",
                "localhost:9097","localhost:9098","localhost:9099");

        // Determine which ids to display based on changes seen anywhere.
        Map<Long, Map<String,Object>> byId = new TreeMap<>();
        java.util.Set<Long> ids = new java.util.TreeSet<>();

        for (String node : allNodes) {
            String label = nodeLabel(node);
            try {
                String body = clientRouter.httpGet(clientRouter.httpBaseForGrpc(node) + "/api/printDBChanged");
                List<Map<String,Object>> parsed = mapper.readValue(body, new TypeReference<>() {});
                for (Map<String,Object> row : parsed) {
                    Object idObj = row.get("id");
                    if (idObj == null) continue;
                    long id = Long.parseLong(String.valueOf(idObj));
                    ids.add(id);
                    byId.computeIfAbsent(id, k -> new HashMap<>());
                }
            } catch (Exception e) {
                log.warn("printDBSummary fetch failed for {}: {}", node, e.toString());
            }
        }

        // Fetch canonical balances from customer_account per node for the collected ids.
        for (Long id : ids) {
            Map<String,Object> perNode = byId.computeIfAbsent(id, k -> new HashMap<>());
            for (String node : allNodes) {
                String label = nodeLabel(node);
                Long bal = fetchBalance(node, id);
                if (bal != null) perNode.put(label, bal);
            }
        }

        List<String> out = new ArrayList<>();
        for (Map.Entry<Long, Map<String,Object>> entry : byId.entrySet()) {
            StringBuilder sb = new StringBuilder();
            sb.append(entry.getKey()).append(" : ");
            Map<String,Object> perNode = entry.getValue();
            for (int i = 1; i <= 9; i++) {
                String lbl = "n" + i;
                Object bal = perNode.get(lbl);
                sb.append(lbl).append(":").append(bal == null ? "null" : bal.toString());
                if (i != 9) sb.append(", ");
            }
            out.add(sb.toString());
        }
        return out;
    }

    private Long fetchBalance(String node, long id) {
        try {
            String body = clientRouter.httpGet(clientRouter.httpBaseForGrpc(node) + "/admin/account/" + id);
            Map<String, Object> parsed = mapper.readValue(body, new TypeReference<>() {});
            Object balObj = parsed.get("balance");
            if (balObj == null) return null;
            return Long.parseLong(String.valueOf(balObj));
        } catch (Exception e) {
//            log.warn("printDBSummary balance fetch failed for {} id {}: {}", node, id, e.toString());
            return null;
        }
    }
}
