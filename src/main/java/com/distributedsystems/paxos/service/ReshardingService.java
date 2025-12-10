package com.distributedsystems.paxos.service;

import com.distributedsystems.paxos.apiGateway.ClientRouter;
import com.distributedsystems.paxos.model.TransactionBlock;
import com.distributedsystems.paxos.model.ReshardMapping;
import com.distributedsystems.paxos.repository.ReshardMappingRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;

@Service
@Profile("!client")
public class ReshardingService {
    private static final Logger log = LoggerFactory.getLogger(ReshardingService.class);

    public record ReshardMove(long recordId, String fromShard, String toShard) {}

    private final CopyOnWriteArrayList<ReshardMove> lastMoves = new CopyOnWriteArrayList<>();
    private final com.distributedsystems.paxos.service.ShardRoutingService routingService;
    private final com.distributedsystems.paxos.repository.TransactionBlockRepository txRepo;
    private final ClientRouter clientRouter;
    private final com.distributedsystems.paxos.service.ShardResolver shardResolver;
    private final ReshardMappingRepository reshardMappingRepository;

    public ReshardingService(com.distributedsystems.paxos.service.ShardRoutingService routingService,
                             com.distributedsystems.paxos.repository.TransactionBlockRepository txRepo,
                             ClientRouter clientRouter,
                             com.distributedsystems.paxos.service.ShardResolver shardResolver,
                             ReshardMappingRepository reshardMappingRepository) {
        this.routingService = routingService;
        this.txRepo = txRepo;
        this.clientRouter = clientRouter;
        this.shardResolver = shardResolver;
        this.reshardMappingRepository = reshardMappingRepository;
    }

    public Map<Long,String> currentMapping() {
        return routingService.snapshotMapping();
    }

    public List<ReshardMove> computeAndApplyResharding(List<com.distributedsystems.paxos.service.TransferOp> ops) {
        List<TransactionBlock> committed = txRepo.findAllByOrderBySequenceAsc();
        boolean hasOps = ops != null && !ops.isEmpty();
        boolean hasCommitted = committed != null && !committed.isEmpty();
        if (!hasOps && !hasCommitted) {
            log.warn("Resharding skipped: no ops/committed entries available");
            return List.of();
        }

        log.info("Resharding starting: lastSetOps={} sample={}", hasOps ? ops.size() : 0,
                hasOps ? ops.stream().limit(3).toList() : List.of());
        Map<Long, String> oldMap = routingService.snapshotMapping();
        Map<Long, String> newMap = greedyPartition(oldMap, ops, committed);

        // Determine moves
        List<ReshardMove> moves = new ArrayList<>();
        for (Map.Entry<Long, String> e : newMap.entrySet()) {
            String oldShard = normalizeShard(oldMap.getOrDefault(e.getKey(), defaultShard(e.getKey())));
            String newShard = normalizeShard(e.getValue());
            if (oldShard != null && newShard != null && !oldShard.equalsIgnoreCase(newShard)) {
                moves.add(new ReshardMove(e.getKey(), oldShard, newShard));
            }
        }

        routingService.updateMapping(newMap);
        shardResolver.updateMapping(newMap);
        persistMoves(moves);
        replicateMappingToCluster(moves);
        migrateData(moves, oldMap, newMap);

        lastMoves.clear();
        lastMoves.addAll(moves);
        log.info("Resharding executed. Accounts considered={} Moves recorded: {}. Mapping size={}",
                newMap.size(), lastMoves.size(), newMap.size());
        if (!lastMoves.isEmpty()) {
            String sample = lastMoves.size() > 20 ? lastMoves.subList(0, 20).toString() : lastMoves.toString();
            log.info("Resharding moves (first {} of {}): {}", Math.min(lastMoves.size(), 20), lastMoves.size(), sample);
        }
        return List.copyOf(lastMoves);
    }

    private void persistMoves(List<ReshardMove> moves) {
        if (moves == null || moves.isEmpty()) return;
        for (ReshardMove m : moves) {
            ReshardMapping mapping = new ReshardMapping(m.recordId(), m.fromShard(), m.toShard());
            reshardMappingRepository.save(mapping);
        }
    }

    public void upsertMappings(List<ReshardMove> moves) {
        if (moves == null || moves.isEmpty()) return;
        persistMoves(moves);
        // Apply to in-memory routing so remote nodes honor the new mapping without requiring a restart.
        Map<Long, String> current = new java.util.HashMap<>(shardResolverRoutingSnapshot());
        for (ReshardMove m : moves) {
            current.put(m.recordId(), m.toShard());
        }
        shardResolver.updateMapping(current);
    }

    private void replicateMappingToCluster(List<ReshardMove> moves) {
        if (moves == null || moves.isEmpty()) return;
        try {
            var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
            byte[] body = mapper.writeValueAsBytes(moves);
            for (String member : clientRouter.allMembers()) {
                try {
                    String url = clientRouter.httpBaseForGrpc(member) + "/admin/reshardMapping";
                    clientRouter.httpPost(url, body, "application/json");
                } catch (Exception e) {
                    log.warn("replicateMappingToCluster failed for {}: {}", member, e.toString());
                }
            }
        } catch (Exception e) {
            log.warn("replicateMappingToCluster serialization failed: {}", e.toString());
        }
    }

    private Map<Long, String> shardResolverRoutingSnapshot() {
        try {
            return shardResolverRoutingService().snapshotMapping();
        } catch (Exception e) {
            return new java.util.HashMap<>();
        }
    }

    private com.distributedsystems.paxos.service.ShardRoutingService shardResolverRoutingService() {
        // Access via reflection to avoid new wiring changes; ShardResolver already has routing service.
        try {
            var f = shardResolver.getClass().getDeclaredField("routingService");
            f.setAccessible(true);
            return (com.distributedsystems.paxos.service.ShardRoutingService) f.get(shardResolver);
        } catch (Exception e) {
            return new com.distributedsystems.paxos.service.ShardRoutingService();
        }
    }

    private String normalizeShard(String shard) {
        if (shard == null) {
            return null;
        }
        String s = shard.trim().toLowerCase();
        return s.isEmpty() ? null : s;
    }

    private Map<Long, String> greedyPartition(Map<Long,String> oldMap,
                                              List<com.distributedsystems.paxos.service.TransferOp> ops,
                                              List<TransactionBlock> committed) {
        Map<Long, String> base = new HashMap<>(defaultMapping());
        if (oldMap != null) base.putAll(oldMap);

        Map<Long, Long> degree = new HashMap<>();
        Map<Long, Set<Long>> adj = new HashMap<>();
        addEdgesFromOps(ops, degree, adj);
        addEdgesFromCommitted(committed, degree, adj);

        List<Long> accounts = new ArrayList<>(degree.keySet());
        accounts.sort((x, y) -> Long.compare(degree.getOrDefault(y, 0L), degree.getOrDefault(x, 0L)));

        Map<Long, String> newMap = new HashMap<>(base);
        Map<String, Integer> bucketSizes = new HashMap<>();
        bucketSizes.put("c1", 0);
        bucketSizes.put("c2", 0);
        bucketSizes.put("c3", 0);

        for (Long acc : accounts) {
            String bestShard = base.getOrDefault(acc, defaultShard(acc));
            long bestCost = Long.MAX_VALUE;
            for (String shard : List.of("c1","c2","c3")) {
                long cost = 0;
                for (Long neighbor : adj.getOrDefault(acc, Set.of())) {
                    String neighShard = newMap.getOrDefault(neighbor, base.getOrDefault(neighbor, defaultShard(neighbor)));
                    if (!shard.equalsIgnoreCase(neighShard)) cost++;
                }
                if (cost < bestCost || (cost == bestCost && bucketSizes.get(shard) < bucketSizes.get(bestShard))) {
                    bestCost = cost;
                    bestShard = shard;
                }
            }
            newMap.put(acc, bestShard);
            bucketSizes.put(bestShard, bucketSizes.get(bestShard) + 1);
        }
        return newMap;
    }

    private void addEdgesFromOps(List<com.distributedsystems.paxos.service.TransferOp> ops,
                                 Map<Long, Long> degree,
                                 Map<Long, Set<Long>> adj) {
        if (ops == null) return;
        for (com.distributedsystems.paxos.service.TransferOp op : ops) {
            long a = parse(op.getFrom());
            long b = parse(op.getTo());
            if (a == 0 || b == 0) continue;
            degree.merge(a, 1L, Long::sum);
            degree.merge(b, 1L, Long::sum);
            adj.computeIfAbsent(a, k -> new HashSet<>()).add(b);
            adj.computeIfAbsent(b, k -> new HashSet<>()).add(a);
        }
    }

    private void addEdgesFromCommitted(List<TransactionBlock> txs,
                                       Map<Long, Long> degree,
                                       Map<Long, Set<Long>> adj) {
        if (txs == null) return;
        for (TransactionBlock tb : txs) {
            if (tb.getFromAccountId() == null || tb.getToAccountId() == null) continue;
            long a = parse(tb.getFromAccountId());
            long b = parse(tb.getToAccountId());
            if (a == 0 || b == 0) continue;
            degree.merge(a, 1L, Long::sum);
            degree.merge(b, 1L, Long::sum);
            adj.computeIfAbsent(a, k -> new HashSet<>()).add(b);
            adj.computeIfAbsent(b, k -> new HashSet<>()).add(a);
        }
    }

    private Map<Long,String> defaultMapping() {
        Map<Long,String> m = new HashMap<>();
        for (long i = 1; i <= 3000; i++) m.put(i, "c1");
        for (long i = 3001; i <= 6000; i++) m.put(i, "c2");
        for (long i = 6001; i <= 9000; i++) m.put(i, "c3");
        return m;
    }
    private String defaultShard(Long id) {
        if (id == null) return "c1";
        if (id >= 1 && id <= 3000) return "c1";
        if (id >= 3001 && id <= 6000) return "c2";
        if (id >= 6001 && id <= 9000) return "c3";
        return "c1";
    }

    private long parse(String id) {
        try {
            return Long.parseLong(id);
        } catch (Exception e) {
            // attempt to extract digits
            String digits = id == null ? "" : id.replaceAll("\\D+", "");
            if (digits.isEmpty()) return 0;
            try { return Long.parseLong(digits); } catch (Exception ex) { return 0; }
        }
    }

    private void migrateData(List<ReshardMove> moves, Map<Long,String> oldMap, Map<Long,String> newMap) {
        for (ReshardMove m : moves) {
            try {
                String logicalName = String.valueOf(m.recordId());
                AccountRow src = fetchAccountByName(logicalName, m.fromShard());
                if (src == null) {
                    log.warn("Migration skipped for {}: source row not found on {}", logicalName, m.fromShard());
                    continue;
                }
                // Insert to all nodes in destination shard with SAME id/name/balance
                AccountRow toInsert = new AccountRow(src.id(), logicalName, src.balance());
                replicateInsertToShard(toInsert, m.toShard());
                // Delete from all nodes in source shard by logical name
                replicateDeleteByName(logicalName, m.fromShard());
            } catch (Exception e) {
                log.warn("Migration failed for {}: {}", m.recordId(), e.toString());
            }
        }
    }
    private record AccountRow(long id, String name, long balance) {}

    private AccountRow fetchAccount(long id, String fromShard) {
        String leader = canonicalLeader(fromShard);
        String url = clientRouter.httpBaseForGrpc(leader) + "/admin/account/" + id;
        try {
            String body = clientRouter.httpGet(url);
            com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
            @SuppressWarnings("unchecked")
            Map<String,Object> map = mapper.readValue(body, Map.class);
            if (map == null || map.isEmpty()) return null;
            long foundId = Long.parseLong(String.valueOf(map.get("id")));
            String name = String.valueOf(map.getOrDefault("name", String.valueOf(foundId)));
            long bal = Long.parseLong(String.valueOf(map.getOrDefault("balance", 10L)));
            return new AccountRow(foundId, name, bal);
        } catch (Exception e) {
            log.warn("fetchAccount failed for {} from {}: {}", id, fromShard, e.toString());
            return null;
        }
    }

    private AccountRow fetchAccountByName(String name, String shard) {
        String leader = canonicalLeader(shard);
        String url = clientRouter.httpBaseForGrpc(leader) + "/admin/account/byName/" + name;
        try {
            String body = clientRouter.httpGet(url);
            com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
            @SuppressWarnings("unchecked")
            Map<String,Object> map = mapper.readValue(body, Map.class);
            if (map == null || map.isEmpty()) return null;
            long foundId = Long.parseLong(String.valueOf(map.get("id")));
            String nm = String.valueOf(map.getOrDefault("name", name));
            long bal = Long.parseLong(String.valueOf(map.getOrDefault("balance", 10L)));
            return new AccountRow(foundId, nm, bal);
        } catch (Exception e) {
            return null;
        }
    }



    private List<String> shardPeers(String shardName) {
        String norm = shardName == null ? "" : shardName.toLowerCase();
        return switch (norm) {
            case "c1" -> List.of("localhost:9091", "localhost:9092", "localhost:9093");
            case "c2" -> List.of("localhost:9094", "localhost:9095", "localhost:9096");
            case "c3" -> List.of("localhost:9097", "localhost:9098", "localhost:9099");
            default -> List.of();
        };
    }

    private void replicateInsertToShard(AccountRow row, String shard) {
        for (String peer : shardPeers(shard)) {
            try {
                String url = clientRouter.httpBaseForGrpc(peer) + "/admin/setBalance";
                Map<String,Object> payload = Map.of("id", row.id(), "name", row.name(), "balance", row.balance());
                com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
                byte[] body = mapper.writeValueAsBytes(payload);
                clientRouter.httpPost(url, body, "application/json");
            } catch (Exception e) {
                log.warn("replicateInsertToShard failed for {} on {}: {}", row.id(), shard, e.toString());
            }
        }
    }

    private void replicateDeleteByName(String name, String shard) {
        for (String peer : shardPeers(shard)) {
            try {
                String url = clientRouter.httpBaseForGrpc(peer) + "/admin/account/byName/" + name;
                clientRouter.httpDelete(url);
            } catch (Exception e) {
                log.warn("replicateDeleteByName failed for {} on {}: {}", name, shard, e.toString());
            }
        }
    }

    private String canonicalLeader(String shardName) {
        String norm = shardName.toLowerCase();
        return switch (norm) {
            case "c1" -> "localhost:9091";
            case "c2" -> "localhost:9094";
            case "c3" -> "localhost:9097";
            default -> "localhost:9091";
        };
    }

    public List<ReshardMove> printReshard() {
        return List.copyOf(lastMoves);
    }
}
