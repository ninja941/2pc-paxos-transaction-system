package com.distributedsystems.paxos.service;

import com.distributedsystems.paxos.proto.Paxos;
import com.distributedsystems.paxos.proto.Paxos.AcceptEntry;
import com.distributedsystems.paxos.proto.Paxos.AcceptRequest;
import com.distributedsystems.paxos.proto.Paxos.CommitRequest;
import com.distributedsystems.paxos.proto.Paxos.Sequence;
import com.distributedsystems.paxos.proto.Paxos.TxPhase;
import com.distributedsystems.paxos.service.phaseServiceImpl.AcceptPhaseServiceImpl;
import com.distributedsystems.paxos.service.phaseServiceImpl.CommitPhaseServiceImpl;
import com.distributedsystems.paxos.state.NodeState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.TimeUnit;

@Service
@Profile("!client")
public class Participant2pcService {
    private static final Logger log = LoggerFactory.getLogger(Participant2pcService.class);

    private final NodeState ns;
    private final AcceptPhaseServiceImpl acceptSvc;
    private final CommitPhaseServiceImpl commitSvc;
    private final ShardResolver shardResolver;
    private final com.distributedsystems.paxos.service.LockManager lockManager;
    private final Map<String, Long> txSeqByKey = new ConcurrentHashMap<>();
    private final Map<String, ManagedChannel> channelCache = new ConcurrentHashMap<>();
    private final AtomicReference<String> lastFailureReason = new AtomicReference<>();

    public Participant2pcService(NodeState ns,
                                 AcceptPhaseServiceImpl acceptSvc,
                                 CommitPhaseServiceImpl commitSvc,
                                 ShardResolver shardResolver,
                                 com.distributedsystems.paxos.service.LockManager lockManager) {
        this.ns = ns;
        this.acceptSvc = acceptSvc;
        this.commitSvc = commitSvc;
        this.shardResolver = shardResolver;
        this.lockManager = lockManager;
    }

    /** Participant PREPARE from coordinator: runs local Paxos with phase=PREPARE on this shard. */
    public boolean onPrepareFromCoordinator(Paxos.ClientRequest cr, String shardName) {
        log.debug("[{}] participant PREPARE enter shard={} clientId={} ts={}", ns.getSelfNodeId(), shardName,
                cr.getClientId(), cr.getTimestamp());
        return acceptAndCommitAcrossShard(cr, shardName, TxPhase.PHASE_PREPARE);
    }

    /** Participant COMMIT/ABORT from coordinator: runs local Paxos with phase=C/A on this shard. */
    public boolean onOutcomeFromCoordinator(Paxos.ClientRequest cr, String shardName, TxPhase outcome) {
        log.debug("[{}] participant OUTCOME={} enter shard={} clientId={} ts={}", ns.getSelfNodeId(), outcome, shardName,
                cr.getClientId(), cr.getTimestamp());
        return acceptAndCommitAcrossShard(cr, shardName, outcome, true);
    }

    private boolean acceptAndCommitAcrossShard(Paxos.ClientRequest cr, String shardName, TxPhase phase) {
        return acceptAndCommitAcrossShard(cr, shardName, phase, phase != TxPhase.PHASE_PREPARE);
    }

    private boolean acceptAndCommitAcrossShard(Paxos.ClientRequest cr, String shardName, TxPhase phase, boolean reusePrepare) {
        long seq;
        String key = txKey(cr);
        if (reusePrepare) {
            Long cached = txSeqByKey.get(key);
            if (cached == null) {
                seq = Math.max(ns.getLastCommittedSeq() + 1, ns.nextProposalSeq());
                log.warn("[{}] participant {} missing prepare seq for tx {}; using fallback seq={}", ns.getSelfNodeId(),
                        phase, key, seq);
            } else {
                seq = cached;
            }
        } else {
            seq = Math.max(ns.nextProposalSeq(), ns.getLastCommittedSeq() + 1);
            txSeqByKey.put(key, seq);
        }
        long ballot = ns.getHighestBallotSeen();
        boolean locked = false;
        boolean success = false;
        lastFailureReason.set(null);
        // Only lock on PREPARE; COMMIT/ABORT reuse existing lock/WAL.
        if (phase == TxPhase.PHASE_PREPARE) {
            try {
                if (cr.hasValue() && cr.getValue().hasTransfer()) {
                    String to = cr.getValue().getTransfer().getTo();
                    locked = lockManager.tryLock(shardName, seq, Set.of(to));
                    if (!locked) {
                        log.warn("[{}] participant {} lock busy shard={} seq={} to={}", ns.getSelfNodeId(), phase, shardName, seq, to);
                        lastFailureReason.set("participant_cluster_record_locked");
                        return false;
                    }
                }
            } catch (Exception e) {
                log.warn("[{}] participant {} lock exception shard={} seq={}: {}", ns.getSelfNodeId(), phase, shardName, seq, e.toString());
                lastFailureReason.set("participant_prepare_failed");
                return false;
            }
        }
        AcceptEntry entry = AcceptEntry.newBuilder()
                .setSequence(Sequence.newBuilder().setValue(seq))
                .setBallot(Paxos.Ballot.newBuilder().setNumber(ballot))
                .setRequest(cr)
                .setPhase(phase)
                .setShard(shardName)
                .build();
        try {
            List<String> peers = shardPeers(shardResolver.shardFromName(shardName));
            int majority = (peers.size() / 2) + 1;
            int acks = 0;
            for (String peer : peers) {
                try {
                    if (peer.equals(ns.getSelfNodeId())) {
                        acceptSvc.onAccept(AcceptRequest.newBuilder()
                                .setFrom(Paxos.NodeId.newBuilder().setId(ns.getSelfNodeId()))
                                .setEntry(entry)
                                .build());
                        acks++;
                    } else {
                        var r = callAccept(peer, entry);
                        if (r != null && r.getOk()) acks++;
                    }
                } catch (Exception ignored) { }
                if (acks >= majority) break;
            }
            if (acks < majority) {
                log.warn("[{}] participant {} quorum not reached (acks={}/{})", ns.getSelfNodeId(), phase, acks, peers.size());
                lastFailureReason.set("participant_prepare_failed");
                return false;
            }

        // commit apply locally
        commitSvc.onCommit(CommitRequest.newBuilder()
                .setFrom(Paxos.NodeId.newBuilder().setId(ns.getSelfNodeId()))
                .setEntry(entry)
                .build());
            // fanout commit to peers
            for (String peer : peers) {
                if (peer.equals(ns.getSelfNodeId())) continue;
                try { callCommit(peer, entry); } catch (Exception ignored) {}
            }
            log.debug("[{}] participant {} success shard={} seq={} ballot={} acks={}/{}", ns.getSelfNodeId(), phase,
                    shardName, seq, ballot, acks, peers.size());
            if (phase != TxPhase.PHASE_PREPARE) {
                txSeqByKey.remove(key);
            }
            success = true;
            return true;
        } catch (Exception e) {
            log.warn("[{}] participant {} failed seq={}: {}", ns.getSelfNodeId(), phase, seq, e.toString());
            lastFailureReason.set("participant_prepare_failed");
            return false;
        } finally {
            // Release on failure, or after COMMIT/ABORT phases complete.
            if ((phase != TxPhase.PHASE_PREPARE || !success) && locked) {
                try {
                    lockManager.release(shardName, seq);
                } catch (Exception ignore) { }
            }
        }
    }

    public String getLastFailureReason() {
        return lastFailureReason.getAndSet(null);
    }

    private List<String> shardPeers(com.distributedsystems.paxos.service.ShardResolver.Shard shard) {
        // Quorum MUST be based on full configured membership, not live set.
        return new java.util.ArrayList<>(shardResolver.defaultPeersFor(shard));
    }

    private Paxos.AcceptedReply callAccept(String peer, AcceptEntry entry) {
        try {
            return stub(peer)
                    .withDeadlineAfter(2, TimeUnit.SECONDS)
                    .accept(AcceptRequest.newBuilder()
                            .setFrom(Paxos.NodeId.newBuilder().setId(ns.getSelfNodeId()))
                            .setEntry(entry)
                            .build());
        } catch (StatusRuntimeException e) {
            log.warn("[{}] participant ACCEPT rpc to {} failed: {}", ns.getSelfNodeId(), peer, e.toString());
            return null;
        }
    }

    private void callCommit(String peer, AcceptEntry entry) {
        try {
            stub(peer)
                    .withDeadlineAfter(2, TimeUnit.SECONDS)
                    .commit(CommitRequest.newBuilder()
                            .setFrom(Paxos.NodeId.newBuilder().setId(ns.getSelfNodeId()))
                            .setEntry(entry)
                            .build());
        } catch (StatusRuntimeException e) {
            log.warn("[{}] participant COMMIT rpc to {} failed: {}", ns.getSelfNodeId(), peer, e.toString());
        }
    }

    private com.distributedsystems.paxos.proto.PaxosServiceGrpc.PaxosServiceBlockingStub stub(String peer) {
        ManagedChannel ch = channelCache.computeIfAbsent(peer, p ->
                ManagedChannelBuilder.forTarget(p)
                        .usePlaintext()
                        .keepAliveTime(60, TimeUnit.SECONDS)
                        .keepAliveWithoutCalls(true)
                        .build());
        return com.distributedsystems.paxos.proto.PaxosServiceGrpc.newBlockingStub(ch);
    }

    private String txKey(Paxos.ClientRequest cr) {
        return cr.getClientId() + "-" + cr.getTimestamp();
    }
}
