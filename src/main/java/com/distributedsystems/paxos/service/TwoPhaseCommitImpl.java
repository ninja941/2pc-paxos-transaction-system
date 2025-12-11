/*
 * Decompiled with CFR 0.152.
 * 
 * Could not load the following classes:
 *  io.grpc.Channel
 *  io.grpc.ManagedChannel
 *  io.grpc.ManagedChannelBuilder
 *  io.grpc.StatusRuntimeException
 *  org.slf4j.Logger
 *  org.slf4j.LoggerFactory
 *  org.springframework.beans.factory.annotation.Value
 *  org.springframework.context.annotation.Profile
 *  org.springframework.stereotype.Service
 */
package com.distributedsystems.paxos.service;

import com.distributedsystems.paxos.model.CustomerAccount;
import com.distributedsystems.paxos.proto.Paxos;
import com.distributedsystems.paxos.proto.PaxosServiceGrpc;
import com.distributedsystems.paxos.repository.CustomerAccountRepository;
import com.distributedsystems.paxos.service.LockManager;
import com.distributedsystems.paxos.service.Participant2pcService;
import com.distributedsystems.paxos.service.ShardResolver;
import com.distributedsystems.paxos.service.phaseServiceImpl.AcceptPhaseServiceImpl;
import com.distributedsystems.paxos.service.phaseServiceImpl.CommitPhaseServiceImpl;
import com.distributedsystems.paxos.state.NodeState;
import io.grpc.Channel;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

@Service
@Profile(value={"!client"})
public class TwoPhaseCommitImpl {
    private static final Logger log = LoggerFactory.getLogger(TwoPhaseCommitImpl.class);
    private final NodeState nodeState;
    private final AcceptPhaseServiceImpl acceptPhaseService;
    private final CommitPhaseServiceImpl commitPhaseService;
    private final Participant2pcService participant2pcService;
    private final ShardResolver shardResolver;
    private final LockManager lockManager;
    private final CustomerAccountRepository accountRepo;
    private volatile String lastAbortReason = null;
    private final Map<String, ManagedChannel> channelCache = new ConcurrentHashMap<String, ManagedChannel>();
    private final Map<ShardResolver.Shard, AtomicLong> shardSeq = new ConcurrentHashMap<ShardResolver.Shard, AtomicLong>();
    @Value(value="${paxos.accept.rpcTimeoutMillis:1000}")
    private long acceptRpcTimeoutMillis;
    @Value(value="${paxos.accept.baseBackoffMillis:150}")
    private long acceptBaseBackoffMillis;
    @Value(value="${paxos.accept.jitterMillis:150}")
    private long acceptJitterMillis;
    @Value(value="${paxos.2pc.prepareTimeoutMillis:1200}")
    private long coordinatorPrepareTimeoutMillis;
    @Value(value="${paxos.2pc.participantPrepareTimeoutMillis:1200}")
    private long participantPrepareTimeoutMillis;
    @Value(value="${paxos.2pc.commitTimeoutMillis:1200}")
    private long coordinatorCommitTimeoutMillis;

    public TwoPhaseCommitImpl(NodeState nodeState, AcceptPhaseServiceImpl acceptPhaseService, CommitPhaseServiceImpl commitPhaseService, Participant2pcService participant2pcService, ShardResolver shardResolver, LockManager lockManager, CustomerAccountRepository accountRepo) {
        this.nodeState = nodeState;
        this.acceptPhaseService = acceptPhaseService;
        this.commitPhaseService = commitPhaseService;
        this.participant2pcService = participant2pcService;
        this.shardResolver = shardResolver;
        this.lockManager = lockManager;
        this.accountRepo = accountRepo;
    }

    public void resetShardSequences() {
        this.shardSeq.clear();
        ShardResolver.Shard[] shardArray = ShardResolver.Shard.values();
        int n = shardArray.length;
        int n2 = 0;
        while (n2 < n) {
            ShardResolver.Shard s = shardArray[n2];
            this.shardSeq.put(s, new AtomicLong(1L));
            ++n2;
        }
    }

    public boolean proposeTwoPhase(String clientId, long clientTsMillis, String from, String to, long amount) {
        this.lastAbortReason = null;
        if (this.nodeState.isUnavailableForSet()) {
            log.warn("[{}] Ignoring 2PC propose while node unavailable", (Object)this.nodeState.getSelfNodeId());
            this.lastAbortReason = "unavailable";
            return false;
        }
        if (this.nodeState.isForceFailedForSet()) {
            return false;
        }
        if (!this.nodeState.isLeader()) {
            int i = 0;
            while (i < 3 && !this.nodeState.isLeader()) {
                try {
                    Thread.sleep(300L);
                }
                catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
                ++i;
            }
            if (!this.nodeState.isLeader()) {
                return false;
            }
        }
        ShardResolver.Shard coordinatorShard = this.shardResolver.shardForAccount(from);
        ShardResolver.Shard participantShard = this.shardResolver.shardForAccount(to);
        CustomerAccount sender = this.accountRepo.findByName(from).orElse(null);
        if (sender == null || sender.getBalance() < amount) {
            log.warn("[{}] 2PC coord abort: insufficient funds or missing sender {} bal={} needs={}", new Object[]{this.nodeState.getSelfNodeId(), from, sender == null ? null : sender.getBalance(), amount});
            this.lastAbortReason = "insufficient_funds";
            return false;
        }
        long coordSeq = Math.max(this.nodeState.nextProposalSeq(), this.nodeState.getLastCommittedSeq() + 1L);
        long ballotNum = this.nodeState.getHighestBallotSeen();
        List<String> coordPeers = this.shardPeers(coordinatorShard);
        Paxos.AcceptEntry coordPrepare = Paxos.AcceptEntry.newBuilder().setSequence(Paxos.Sequence.newBuilder().setValue(coordSeq)).setBallot(Paxos.Ballot.newBuilder().setNumber(ballotNum).setProposer(Paxos.NodeId.newBuilder().setId(this.nodeState.getSelfNodeId()))).setRequest(Paxos.ClientRequest.newBuilder().setClientId(clientId).setTimestamp(clientTsMillis).setValue(Paxos.ClientRequestValue.newBuilder().setTransfer(Paxos.Transfer.newBuilder().setFrom(from).setTo(to).setAmount(amount)))).setPhase(Paxos.TxPhase.PHASE_PREPARE).setShard(this.shardResolver.shardName(coordinatorShard)).build();
        if (!this.lockManager.tryLock(this.shardResolver.shardName(coordinatorShard), coordSeq, Set.of(from))) {
            log.warn("[{}] 2PC coord lock failed shard={} seq={} from={}", new Object[]{this.nodeState.getSelfNodeId(), this.shardResolver.shardName(coordinatorShard), coordSeq, from});
            this.lastAbortReason = "lock_busy";
            return false;
        }
        boolean success = false;
        long prepareStart = System.currentTimeMillis();
        try {
            boolean prepareOk = this.acceptLocalAndPeers(coordPeers, coordPrepare);
            boolean prepareTimedOut = System.currentTimeMillis() - prepareStart > this.coordinatorPrepareTimeoutMillis;
            if (!prepareOk || prepareTimedOut) {
                log.warn("[{}] 2PC coord PREPARE quorum failed shard={} seq={} timedOut={}", new Object[]{this.nodeState.getSelfNodeId(), this.shardResolver.shardName(coordinatorShard), coordSeq, prepareTimedOut});
                // No coordinator quorum in prepare → skip so client retries later.
                this.lastAbortReason = prepareTimedOut ? "prepare_timeout" : "prepare_quorum_failed";
                return false;
            }
            this.commitPhaseService.onCommit(Paxos.CommitRequest.newBuilder().setFrom(Paxos.NodeId.newBuilder().setId(this.nodeState.getSelfNodeId())).setEntry(coordPrepare).build());
            this.fanoutCommitToPeers(coordPeers, Paxos.CommitRequest.newBuilder().setFrom(Paxos.NodeId.newBuilder().setId(this.nodeState.getSelfNodeId())).setEntry(coordPrepare).build());
            String participantLeader = this.pickShardLeader(participantShard);
            long participantStart = System.currentTimeMillis();
            boolean participantOk = this.participant2pcServiceOnRemotePrepare(participantLeader, clientId, clientTsMillis, from, to, amount, participantShard);
            boolean participantTimedOut = System.currentTimeMillis() - participantStart > this.participantPrepareTimeoutMillis;
            String participantFailure = this.participant2pcService.getLastFailureReason();
            if (!participantOk || participantTimedOut) {
                Paxos.AcceptEntry abortEntry = Paxos.AcceptEntry.newBuilder(coordPrepare).setPhase(Paxos.TxPhase.PHASE_ABORT).build();
                this.acceptLocalAndPeers(coordPeers, abortEntry);
                this.commitPhaseService.onCommit(Paxos.CommitRequest.newBuilder().setFrom(Paxos.NodeId.newBuilder().setId(this.nodeState.getSelfNodeId())).setEntry(abortEntry).build());
                this.fanoutCommitToPeers(coordPeers, Paxos.CommitRequest.newBuilder().setFrom(Paxos.NodeId.newBuilder().setId(this.nodeState.getSelfNodeId())).setEntry(abortEntry).build());
                this.participant2pcServiceOnRemoteOutcome(participantLeader, clientId, clientTsMillis, from, to, amount, participantShard, Paxos.TxPhase.PHASE_ABORT);
                log.warn("[{}] 2PC participant PREPARE failed; aborted locally shard={} seq={}", new Object[]{this.nodeState.getSelfNodeId(), this.shardResolver.shardName(coordinatorShard), coordSeq});
                if (participantTimedOut) {
                    this.lastAbortReason = "participant_prepare_timeout";
                } else if (participantFailure != null && !participantFailure.isBlank()) {
                    this.lastAbortReason = participantFailure;
                } else {
                    this.lastAbortReason = "participant_prepare_failed";
                }
                return false;
            }
            Paxos.AcceptEntry coordCommit = Paxos.AcceptEntry.newBuilder(coordPrepare).setPhase(Paxos.TxPhase.PHASE_COMMIT).build();
            long commitStart = System.currentTimeMillis();
            boolean coordCommitOk = this.acceptLocalAndPeers(coordPeers, coordCommit);
            boolean coordCommitTimedOut = System.currentTimeMillis() - commitStart > this.coordinatorCommitTimeoutMillis;
            if (!coordCommitOk || coordCommitTimedOut) {
                Paxos.AcceptEntry abortEntry = Paxos.AcceptEntry.newBuilder(coordPrepare).setPhase(Paxos.TxPhase.PHASE_ABORT).build();
                this.acceptLocalAndPeers(coordPeers, abortEntry);
                Paxos.CommitRequest abortReq = Paxos.CommitRequest.newBuilder().setFrom(Paxos.NodeId.newBuilder().setId(this.nodeState.getSelfNodeId())).setEntry(abortEntry).build();
                this.commitPhaseService.onCommit(abortReq);
                this.fanoutCommitToPeers(coordPeers, abortReq);
                this.participant2pcServiceOnRemoteOutcome(participantLeader, clientId, clientTsMillis, from, to, amount, participantShard, Paxos.TxPhase.PHASE_ABORT);
                log.warn("[{}] 2PC coord COMMIT quorum failed shard={} seq={} timedOut={}", new Object[]{this.nodeState.getSelfNodeId(), this.shardResolver.shardName(coordinatorShard), coordSeq, coordCommitTimedOut});
                this.lastAbortReason = coordCommitTimedOut ? "coord_commit_timeout" : "coord_commit_quorum_failed";
                return false;
            }
            this.commitPhaseService.onCommit(Paxos.CommitRequest.newBuilder().setFrom(Paxos.NodeId.newBuilder().setId(this.nodeState.getSelfNodeId())).setEntry(coordCommit).build());
            this.fanoutCommitToPeers(coordPeers, Paxos.CommitRequest.newBuilder().setFrom(Paxos.NodeId.newBuilder().setId(this.nodeState.getSelfNodeId())).setEntry(coordCommit).build());
            boolean partOk = this.participant2pcServiceOnRemoteOutcome(participantLeader, clientId, clientTsMillis, from, to, amount, participantShard, Paxos.TxPhase.PHASE_COMMIT);
            log.info("[{}] 2PC OUTCOME commit participant={} ok={}", new Object[]{this.nodeState.getSelfNodeId(), participantLeader, partOk});
            this.lastAbortReason = partOk ? null : "participant_outcome_failed";
            success = partOk;
            return partOk;
        } finally {
            this.lockManager.release(this.shardResolver.shardName(coordinatorShard), coordSeq);
        }
    }

    public String getLastAbortReason() {
        return this.lastAbortReason;
    }

    private boolean acceptLocalAndPeers(List<String> peers, Paxos.AcceptEntry entry) {
        boolean ok;
        ShardResolver.Shard shard = this.shardResolver.shardForEntry(entry);
        List configured = shard == null ? List.of() : this.shardResolver.defaultPeersFor(shard);
        int quorumSize = configured.isEmpty() ? peers.size() : configured.size();
        int majority = quorumSize / 2 + 1;
        int acks = 0;
        ShardResolver.Shard entryShard = shard;
        List<String> targets = configured.isEmpty() ? peers : configured;
        int i = 0;
        while (i < targets.size()) {
            block10: {
                int remaining;
                String peer;
                block9: {
                    peer = targets.get(i);
                    try {
                        if (entryShard == null || this.shardResolver.shardForNode(peer) == entryShard) break block9;
                        break block10;
                    }
                    catch (Exception exception) {
                        // empty catch block
                    }
                }
                try {
                    if (peer.equals(this.nodeState.getSelfNodeId())) {
                        try {
                            this.acceptPhaseService.onAccept(Paxos.AcceptRequest.newBuilder().setFrom(Paxos.NodeId.newBuilder().setId(this.nodeState.getSelfNodeId())).setEntry(entry).build());
                            ++acks;
                        } catch (Exception selfEx) {
                            String msg = selfEx.getMessage() == null ? "" : selfEx.getMessage().toLowerCase();
                            if (msg.contains("duplicate entry")) {
                                ++acks; // treat duplicate as idempotent ack
                            }
                        }
                    } else {
                        Paxos.AcceptedReply r = ((PaxosServiceGrpc.PaxosServiceBlockingStub)this.stub(peer).withDeadlineAfter(this.acceptRpcTimeoutMillis, TimeUnit.MILLISECONDS)).accept(Paxos.AcceptRequest.newBuilder().setFrom(Paxos.NodeId.newBuilder().setId(this.nodeState.getSelfNodeId())).setEntry(entry).build());
                        if (r.getOk()) {
                            ++acks;
                        }
                    }
                }
                catch (StatusRuntimeException r) {
                    // empty catch block
                }
                if (acks >= majority || acks + (remaining = targets.size() - i - 1) < majority) break;
            }
            ++i;
        }
        boolean bl = ok = acks >= majority;
        if (!ok) {
            log.warn("[{}] ACCEPT quorum failed shard={} seq={} ballot={} acks={}/{}", new Object[]{this.nodeState.getSelfNodeId(), this.shardResolver.shardName(entryShard), entry.getSequence().getValue(), entry.getBallot().getNumber(), acks, quorumSize});
        }
        return ok;
    }

    private void fanoutCommitToPeers(List<String> peers, Paxos.CommitRequest req) {
        for (String peer : peers) {
            if (peer.equals(this.nodeState.getSelfNodeId())) continue;
            try {
                ((PaxosServiceGrpc.PaxosServiceBlockingStub)this.stub(peer).withDeadlineAfter(this.acceptRpcTimeoutMillis, TimeUnit.MILLISECONDS)).commit(req);
            }
            catch (StatusRuntimeException statusRuntimeException) {
                // empty catch block
            }
        }
    }

    private List<String> shardPeers(ShardResolver.Shard s) {
        return this.shardResolver.defaultPeersFor(s);
    }

    private List<String> filterByShard(List<String> live, int ... ports) {
        Set allowed = Arrays.stream(ports).boxed().collect(Collectors.toSet());
        ArrayList<String> out = new ArrayList<String>();
        for (String n : live) {
            try {
                String[] p = n.split(":");
                int port = Integer.parseInt(p[1]);
                if (!allowed.contains(port)) continue;
                out.add(n);
            }
            catch (Exception exception) {
                // empty catch block
            }
        }
        if (!out.isEmpty()) {
            return out;
        }
        int[] nArray = ports;
        int n = ports.length;
        int n2 = 0;
        while (n2 < n) {
            int port = nArray[n2];
            out.add("localhost:" + port);
            ++n2;
        }
        return out;
    }

    private long nextSeqForShard(ShardResolver.Shard shard) {
        return this.shardSeq.computeIfAbsent(shard, s -> new AtomicLong(1L)).getAndIncrement();
    }

    private boolean participant2pcServiceOnRemotePrepare(String participantLeader, String clientId, long clientTsMillis, String from, String to, long amount, ShardResolver.Shard participantShard) {
        if (this.nodeState.isUnavailableForSet()) {
            log.warn("[{}] Ignoring 2PC participant PREPARE while node unavailable", (Object)this.nodeState.getSelfNodeId());
            return false;
        }
        try {
            Paxos.ClientRequest cr = Paxos.ClientRequest.newBuilder().setClientId(clientId).setTimestamp(clientTsMillis).setValue(Paxos.ClientRequestValue.newBuilder().setTransfer(Paxos.Transfer.newBuilder().setFrom(from).setTo(to).setAmount(amount))).build();
            return participantLeader.equals(this.nodeState.getSelfNodeId()) ? this.participant2pcService.onPrepareFromCoordinator(cr, this.shardResolver.shardName(participantShard)) : this.remotePrepare(participantLeader, cr, participantShard);
        }
        catch (Exception e) {
            log.warn("[{}] participant2pcServiceOnRemotePrepare failed: {}", (Object)this.nodeState.getSelfNodeId(), (Object)e.toString());
            return false;
        }
    }

    private boolean participant2pcServiceOnRemoteOutcome(String participantLeader, String clientId, long clientTsMillis, String from, String to, long amount, ShardResolver.Shard participantShard, Paxos.TxPhase outcome) {
        if (this.nodeState.isUnavailableForSet()) {
            log.warn("[{}] Ignoring 2PC participant OUTCOME while node unavailable", (Object)this.nodeState.getSelfNodeId());
            return false;
        }
        try {
            Paxos.ClientRequest cr = Paxos.ClientRequest.newBuilder().setClientId(clientId).setTimestamp(clientTsMillis).setValue(Paxos.ClientRequestValue.newBuilder().setTransfer(Paxos.Transfer.newBuilder().setFrom(from).setTo(to).setAmount(amount))).build();
            return participantLeader.equals(this.nodeState.getSelfNodeId()) ? this.participant2pcService.onOutcomeFromCoordinator(cr, this.shardResolver.shardName(participantShard), outcome) : this.remoteOutcome(participantLeader, cr, participantShard, outcome);
        }
        catch (Exception e) {
            log.warn("[{}] participant2pcServiceOnRemoteOutcome failed: {}", (Object)this.nodeState.getSelfNodeId(), (Object)e.toString());
            return false;
        }
    }

    private boolean remotePrepare(String leader, Paxos.ClientRequest cr, ShardResolver.Shard shard) {
        try {
            log.info("[{}] 2PC PREPARE -> {} shard={} clientId={} ts={}", new Object[]{this.nodeState.getSelfNodeId(), leader, this.shardResolver.shardName(shard), cr.getClientId(), cr.getTimestamp()});
            Paxos.TwoPcReply reply = ((PaxosServiceGrpc.PaxosServiceBlockingStub)this.twoPcStub(leader).withDeadlineAfter(this.acceptRpcTimeoutMillis, TimeUnit.MILLISECONDS)).twoPcPrepare(Paxos.TwoPcRequest.newBuilder().setShard(this.shardResolver.shardName(shard)).setPhase(Paxos.TxPhase.PHASE_PREPARE.name()).setRequest(cr).build());
            log.info("[{}] 2PC PREPARE <- {} ok={}", new Object[]{this.nodeState.getSelfNodeId(), leader, reply.getOk()});
            return reply.getOk();
        }
        catch (Exception e) {
            log.warn("[{}] 2PC PREPARE to {} failed: {}", new Object[]{this.nodeState.getSelfNodeId(), leader, e.toString(), e});
            return false;
        }
    }

    private boolean remoteOutcome(String leader, Paxos.ClientRequest cr, ShardResolver.Shard shard, Paxos.TxPhase outcome) {
        try {
            log.info("[{}] 2PC OUTCOME {} -> {} shard={} clientId={} ts={}", new Object[]{this.nodeState.getSelfNodeId(), outcome, leader, this.shardResolver.shardName(shard), cr.getClientId(), cr.getTimestamp()});
            Paxos.TwoPcReply reply = ((PaxosServiceGrpc.PaxosServiceBlockingStub)this.twoPcStub(leader).withDeadlineAfter(this.acceptRpcTimeoutMillis, TimeUnit.MILLISECONDS)).twoPcOutcome(Paxos.TwoPcRequest.newBuilder().setShard(this.shardResolver.shardName(shard)).setPhase(outcome.name()).setRequest(cr).build());
            log.info("[{}] 2PC OUTCOME {} <- {} ok={}", new Object[]{this.nodeState.getSelfNodeId(), outcome, leader, reply.getOk()});
            return reply.getOk();
        }
        catch (Exception e) {
            log.warn("[{}] 2PC OUTCOME {} to {} failed: {}", new Object[]{this.nodeState.getSelfNodeId(), outcome, leader, e.toString(), e});
            return false;
        }
    }

    private String pickShardLeader(ShardResolver.Shard shard) {
        return switch (shard) {
            case ShardResolver.Shard.C1 -> "localhost:9091";
            case ShardResolver.Shard.C2 -> "localhost:9094";
            case ShardResolver.Shard.C3 -> "localhost:9097";
            default -> throw new MatchException(null, null);
        };
    }

    private PaxosServiceGrpc.PaxosServiceBlockingStub twoPcStub(String peer) {
        return this.stub(peer);
    }

    private PaxosServiceGrpc.PaxosServiceBlockingStub stub(String peer) {
        ManagedChannel ch = this.channelCache.computeIfAbsent(peer, p -> ManagedChannelBuilder.forTarget((String)p).usePlaintext().keepAliveTime(60L, TimeUnit.SECONDS).keepAliveWithoutCalls(true).build());
        return PaxosServiceGrpc.newBlockingStub((Channel)ch);
    }
}
