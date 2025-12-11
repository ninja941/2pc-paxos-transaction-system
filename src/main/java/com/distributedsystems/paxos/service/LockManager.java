package com.distributedsystems.paxos.service;

import org.springframework.stereotype.Component;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;


@Component
public class LockManager {

    private final Map<String, Map<String, Long>> accountLocksByShard = new ConcurrentHashMap<>();

    private final Map<String, Map<Long, Set<String>>> heldByShardSeq = new ConcurrentHashMap<>();

    public synchronized boolean tryLock(String shard, long seq, Set<String> accounts) {
        Map<String, Long> accountLocks = accountLocksByShard.computeIfAbsent(shard, k -> new ConcurrentHashMap<>());
        for (String a : accounts) {
            Long holder = accountLocks.get(a);
            if (holder != null && holder != seq) {
                return false;
            }
        }
        for (String a : accounts) {
            accountLocks.put(a, seq);
        }
        heldByShardSeq.computeIfAbsent(shard, k -> new ConcurrentHashMap<>())
                .computeIfAbsent(seq, k -> new HashSet<>())
                .addAll(accounts);
        return true;
    }

    public synchronized void release(String shard, long seq) {
        if (shard == null) return;
        Map<Long, Set<String>> heldMap = heldByShardSeq.get(shard);
        if (heldMap == null) return;

        Set<String> held = heldMap.remove(seq);
        if (held == null || held.isEmpty()) {
            if (heldMap.isEmpty()) heldByShardSeq.remove(shard);
            return;
        }

        Map<String, Long> accountLocks = accountLocksByShard.get(shard);
        if (accountLocks != null) {
            for (String a : held) {
                Long holder = accountLocks.get(a);
                if (holder != null && holder == seq) {
                    accountLocks.remove(a);
                }
            }
            if (accountLocks.isEmpty()) {
                accountLocksByShard.remove(shard);
            }
        }

        if (heldMap.isEmpty()) {
            heldByShardSeq.remove(shard);
        }
    }

    public synchronized void releaseAll() {
        accountLocksByShard.clear();
        heldByShardSeq.clear();
    }

    public synchronized Set<String> lockedBy(String shard, long seq) {
        return heldByShardSeq.getOrDefault(shard, Map.of()).getOrDefault(seq, Collections.emptySet());
    }

    public synchronized boolean isLocked(String shard, String accountId) {
        if (shard == null || accountId == null) return false;
        Map<String, Long> accountLocks = accountLocksByShard.get(shard);
        return accountLocks != null && accountLocks.containsKey(accountId);
    }

    public synchronized void sweepLocks(String shard, long executedThreshold) {
        if (shard == null) return;
        Map<String, Long> accountLocks = accountLocksByShard.get(shard);
        Map<Long, Set<String>> bySeq = heldByShardSeq.get(shard);
        if (accountLocks == null || bySeq == null) {
            return;
        }
        List<Long> staleSeqs = new ArrayList<>();
        for (Map.Entry<Long, Set<String>> e : bySeq.entrySet()) {
            if (e.getKey() <= executedThreshold) {
                staleSeqs.add(e.getKey());
                for (String acc : e.getValue()) {
                    Long holder = accountLocks.get(acc);
                    if (holder != null && holder.equals(e.getKey())) {
                        accountLocks.remove(acc);
                    }
                }
            }
        }
        for (Long s : staleSeqs) {
            bySeq.remove(s);
        }
        if (accountLocks.isEmpty()) {
            accountLocksByShard.remove(shard);
        }
        if (bySeq.isEmpty()) {
            heldByShardSeq.remove(shard);
        }
    }
}
