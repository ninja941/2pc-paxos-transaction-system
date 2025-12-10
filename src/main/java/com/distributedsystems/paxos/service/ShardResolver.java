package com.distributedsystems.paxos.service;

import com.distributedsystems.paxos.proto.Paxos.AcceptEntry;
import com.distributedsystems.paxos.repository.ReshardMappingRepository;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;

@Component
@Profile("!client")
public class ShardResolver {
    public enum Shard { C1, C2, C3 }

    private static final Map<Shard, List<String>> DEFAULT_PEERS = Map.of(
            Shard.C1, List.of("localhost:9091", "localhost:9092", "localhost:9093"),
            Shard.C2, List.of("localhost:9094", "localhost:9095", "localhost:9096"),
            Shard.C3, List.of("localhost:9097", "localhost:9098", "localhost:9099")
    );

    private final com.distributedsystems.paxos.service.ShardRoutingService routingService;
    private final ReshardMappingRepository reshardMappingRepository;

    public ShardResolver(com.distributedsystems.paxos.service.ShardRoutingService routingService,
                         ReshardMappingRepository reshardMappingRepository) {
        this.routingService = routingService;
        this.reshardMappingRepository = reshardMappingRepository;
    }

    public Shard shardForAccount(String accountId) {
        try {
            long id = Long.parseLong(accountId);
            return routingService.shardForAccount(accountId);
        } catch (NumberFormatException e) {
            return routingService.shardForAccount(accountId);
        }
    }

    public void updateMapping(Map<Long, String> newMap) {
        routingService.updateMapping(newMap);
    }

    public String shardName(Shard s) {
        if(s==null) return null;
        else return s.name().toLowerCase();
    }

    public Shard shardForNode(String grpcNodeId) {
        if (grpcNodeId == null) return Shard.C1;
        if (grpcNodeId.contains("9091") || grpcNodeId.contains("9092") || grpcNodeId.contains("9093")) return Shard.C1;
        if (grpcNodeId.contains("9094") || grpcNodeId.contains("9095") || grpcNodeId.contains("9096")) return Shard.C2;
        return Shard.C3;
    }

    public Shard shardFromName(String shardName) {
        if (shardName == null) return null;
        String normalized = shardName.trim();
        if (normalized.isEmpty()) return null;
        normalized = normalized.toLowerCase();
        return switch (normalized) {
            case "c1" -> Shard.C1;
            case "c2" -> Shard.C2;
            case "c3" -> Shard.C3;
            default -> null;
        };
    }

    public Shard shardForEntry(AcceptEntry entry) {
        if (entry == null) return null;
        Shard shard = shardFromName(entry.getShard());
        if (shard != null) return shard;
        shard = shardFromName(entry.getCoordinatorShard());
        if (shard != null) return shard;
        shard = shardFromName(entry.getParticipantShard());
        if (shard != null) return shard;
        try {
            var cr = entry.getRequest();
            if (cr != null && cr.hasValue() && cr.getValue().hasTransfer()) {
                var transfer = cr.getValue().getTransfer();
                String from = transfer.getFrom();
                if (from != null && !from.isBlank()) {
                    return shardForAccount(from);
                }
            }
        } catch (Exception ignored) {}
        return null;
    }

    public List<String> defaultPeersFor(Shard s) {
        return DEFAULT_PEERS.getOrDefault(s, List.of());
    }

    public List<String> defaultPeersForSelf(String selfNodeId) {
        Shard s = shardForNode(selfNodeId);
        return defaultPeersFor(s);
    }
}
