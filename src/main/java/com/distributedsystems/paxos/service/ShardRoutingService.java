package com.distributedsystems.paxos.service;

import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class ShardRoutingService {

    // Mutable mapping: accountId -> shard name (lowercase)
    private volatile Map<Long, String> accountToShardMap = new ConcurrentHashMap<>();

    public ShardRoutingService() {
        resetToDefault();
    }

    public ShardResolver.Shard shardForAccount(String accountId) {
        try {
            long id = Long.parseLong(accountId);
            String shard = accountToShardMap.get(id);
            return shard == null ? defaultShard(id) : shardFromString(shard);
        } catch (NumberFormatException e) {
            return ShardResolver.Shard.C1;
        }
    }

    public void updateMapping(Map<Long, String> newMap) {
        ConcurrentHashMap<Long, String> next = new ConcurrentHashMap<>();
        if (newMap != null) next.putAll(newMap);
        this.accountToShardMap = next;
    }

    public void resetToDefault() {
        this.accountToShardMap = new ConcurrentHashMap<>(defaultMapping());
    }

    public Map<Long, String> snapshotMapping() {
        return Map.copyOf(accountToShardMap);
    }

    private ShardResolver.Shard defaultShard(long id) {
        if (id >= 1 && id <= 3000) return ShardResolver.Shard.C1;
        if (id >= 3001 && id <= 6000) return ShardResolver.Shard.C2;
        if (id >= 6001 && id <= 9000) return ShardResolver.Shard.C3;
        return ShardResolver.Shard.C1;
    }

    public Map<Long, String> defaultMapping() {
        ConcurrentHashMap<Long, String> defaults = new ConcurrentHashMap<>();
        for (long i = 1; i <= 3000; i++) defaults.put(i, "c1");
        for (long i = 3001; i <= 6000; i++) defaults.put(i, "c2");
        for (long i = 6001; i <= 9000; i++) defaults.put(i, "c3");
        return defaults;
    }

    private ShardResolver.Shard shardFromString(String s) {
        if (s == null) return null;
        return switch (s.trim().toLowerCase()) {
            case "c1" -> ShardResolver.Shard.C1;
            case "c2" -> ShardResolver.Shard.C2;
            case "c3" -> ShardResolver.Shard.C3;
            default -> null;
        };
    }
}
