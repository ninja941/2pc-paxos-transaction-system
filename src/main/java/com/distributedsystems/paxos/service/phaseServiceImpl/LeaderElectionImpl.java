package com.distributedsystems.paxos.service.phaseServiceImpl;

import com.distributedsystems.paxos.model.TransactionBlock;
import com.distributedsystems.paxos.proto.Paxos;
import com.distributedsystems.paxos.proto.PaxosServiceGrpc;
import com.distributedsystems.paxos.repository.CustomerAccountRepository;
import com.distributedsystems.paxos.repository.TransactionBlockRepository;
import com.distributedsystems.paxos.service.LockManager;
import com.distributedsystems.paxos.service.ShardResolver;
import com.distributedsystems.paxos.service.TwoPhaseCommitImpl;
import com.distributedsystems.paxos.service.phaseServiceImpl.AcceptPhaseServiceImpl;
import com.distributedsystems.paxos.service.phaseServiceImpl.CommitPhaseServiceImpl;
import com.distributedsystems.paxos.state.NodeState;
import com.distributedsystems.paxos.util.BallotGenerator;
import io.grpc.Channel;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;
import jakarta.annotation.PreDestroy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.annotation.Profile;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

@Service
@Profile(value={"!client"})
public class LeaderElectionImpl {
    private static final Logger log = LoggerFactory.getLogger(LeaderElectionImpl.class);
    private final NodeState nodeState;
    private final CommitPhaseServiceImpl commitPhaseService;
    private final AcceptPhaseServiceImpl acceptPhaseService;
    private final TransactionBlockRepository transactionBlockRepository;
    private final ShardResolver shardResolver;
    private final LockManager lockManager;
    private final CustomerAccountRepository accountRepo;
    private final TwoPhaseCommitImpl twoPhaseCommit;
    private volatile String lastAbortReason;
    private List<String> members;
    private final List<String> configuredMembers;
    private final Map<String, ManagedChannel> channelCache = new ConcurrentHashMap<String, ManagedChannel>();
    private static final int BASE_ELECTION_TIMEOUT = 3000;
    private static final int ELECTION_JITTER = 2000;
    @Value(value="${paxos.accept.rpcTimeoutMillis:1000}")
    private long acceptRpcTimeoutMillis;
    @Value(value="${paxos.accept.maxAttempts:4}")
    private int acceptMaxAttempts;
    @Value(value="${paxos.accept.baseBackoffMillis:150}")
    private long acceptBaseBackoffMillis;
    @Value(value="${paxos.accept.jitterMillis:150}")
    private long acceptJitterMillis;
    @Value(value="${paxos.prepareThrottleMillis:600}")
    private long prepareThrottleMillis;

    public LeaderElectionImpl(NodeState ns, CommitPhaseServiceImpl commitPhaseService, AcceptPhaseServiceImpl acceptSvc, TransactionBlockRepository transactionBlockRepository, ShardResolver shardResolver, LockManager lockManager, CustomerAccountRepository accountRepo, TwoPhaseCommitImpl twoPhaseCommit, @Value(value="${paxos.nodes}") String membersConfig) {
        String selfId;
        this.nodeState = ns;
        this.commitPhaseService = commitPhaseService;
        this.acceptPhaseService = acceptSvc;
        this.transactionBlockRepository = transactionBlockRepository;
        this.shardResolver = shardResolver;
        this.lockManager = lockManager;
        this.accountRepo = accountRepo;
        this.twoPhaseCommit = twoPhaseCommit;
        this.lastAbortReason = null;
        LinkedHashSet<String> set = new LinkedHashSet<String>();
        if (membersConfig != null && !membersConfig.isBlank()) {
            Arrays.stream(membersConfig.split(",")).map(String::trim).filter(s -> !s.isEmpty()).forEach(set::add);
        }
        if ((selfId = ns.getSelfNodeId()) != null && !selfId.isBlank()) {
            set.add(selfId);
        } else {
            log.warn("Self node id not initialized in constructor; proceeding with config-only membership.");
        }
        this.members = new ArrayList<String>(set);
        this.configuredMembers = new ArrayList<String>(set);
    }

    @EventListener(value={ApplicationReadyEvent.class})
    public void onReady() {
        List<String> shardPeers = this.filteredShardPeers();
        this.members = shardPeers;
        log.info("[{}] Node up. Shard peers={}", (Object)this.nodeState.getSelfNodeId(), shardPeers);
        this.nodeState.initClusterMembers(shardPeers);
        this.enforceDefaultLeader();
    }

    private List<String> livePeers() {
        List<String> peers = this.nodeState.getLiveNodes();
        peers.removeIf(p -> Objects.equals(p, this.nodeState.getSelfNodeId()));
        ShardResolver.Shard selfShard = this.shardResolver.shardForNode(this.nodeState.getSelfNodeId());
        peers.removeIf(p -> this.shardResolver.shardForNode((String)p) != selfShard);
        return peers;
    }

    private List<String> filteredShardPeers() {
        String self = this.nodeState.getSelfNodeId();
        if (self == null || self.isBlank()) {
            return new ArrayList<String>(this.configuredMembers);
        }
        ShardResolver.Shard selfShard = this.shardResolver.shardForNode(self);
        ArrayList<String> out = new ArrayList<String>();
        for (String m : this.configuredMembers) {
            if (this.shardResolver.shardForNode(m) != selfShard) continue;
            out.add(m);
        }
        return out.isEmpty() ? new ArrayList<String>(this.configuredMembers) : out;
    }

    private List<String> shardConfiguredMembers() {
        String self = this.nodeState.getSelfNodeId();
        ShardResolver.Shard shard = this.shardResolver.shardForNode(self);
        ArrayList<String> out = new ArrayList<String>();
        for (String m : this.configuredMembers) {
            try {
                if (this.shardResolver.shardForNode(m) != shard) continue;
                out.add(m);
            }
            catch (Exception exception) {
                // empty catch block
            }
        }
        if (self != null && !self.isBlank() && !out.contains(self)) {
            out.add(self);
        }
        return out.isEmpty() ? new ArrayList<String>(this.configuredMembers) : out;
    }

    private int shardLiveCount() {
        String self = this.nodeState.getSelfNodeId();
        ShardResolver.Shard shard = this.shardResolver.shardForNode(self);
        int count = 0;
        for (String n : this.nodeState.getLiveNodes()) {
            try {
                if (this.shardResolver.shardForNode(n) != shard) continue;
                ++count;
            }
            catch (Exception exception) {
                // empty catch block
            }
        }
        return count;
    }

    public synchronized void handleMembershipChanged(Collection<String> live) {
        String leader;
        boolean leaderLive;
        String self = this.nodeState.getSelfNodeId();
        ShardResolver.Shard selfShard = this.shardResolver.shardForNode(self);
        ArrayList<String> shardLive = new ArrayList<String>();
        for (String n : live) {
            if (this.shardResolver.shardForNode(n) != selfShard) continue;
            shardLive.add(n);
        }
        if (!shardLive.isEmpty()) {
            this.members = shardLive;
            this.nodeState.initClusterMembers(shardLive);
        }
        boolean bl = leaderLive = (leader = this.nodeState.getLeaderId()) != null && live.contains(leader);
        if (!leaderLive && !this.selfInactiveForSet()) {
            log.info("[{}] Membership changed; leader {} not live \u2192 starting election", (Object)self, (Object)leader);
            this.nodeState.forceElectionTimerExpire();
            this.startElection();
        }
    }

    private int liveQuorum() {
        int n = this.shardConfiguredMembers().size();
        return n / 2 + 1;
    }

    private void enforceDefaultLeader() {
        if (this.nodeState.getSelfNodeId() == null) {
            return;
        }
        ShardResolver.Shard shard = this.shardResolver.shardForNode(this.nodeState.getSelfNodeId());
        String canonical = switch (shard) {
            case ShardResolver.Shard.C1 -> "localhost:9091";
            case ShardResolver.Shard.C2 -> "localhost:9094";
            case ShardResolver.Shard.C3 -> "localhost:9097";
            default -> throw new MatchException(null, null);
        };
        this.nodeState.setLeaderId(canonical);
        this.nodeState.resetLeaderTraffic();
        if (this.nodeState.getSelfNodeId().equals(canonical)) {
            this.nodeState.updateHighestBallot(Math.max(1L, this.nodeState.getHighestBallotSeen()));
            log.info("[{}] Acting as default leader for shard {}", (Object)canonical, (Object)shard);
        } else {
            log.info("[{}] Following default leader {} for shard {}", new Object[]{this.nodeState.getSelfNodeId(), canonical, shard});
        }
    }

    @Scheduled(fixedDelay=1000L)
    public void runLeaderPipeline() {
        if (this.selfInactiveForSet()) {
            return;
        }
        if (this.nodeState.isLeader()) {
            this.sendHeartbeats();
            if (this.nodeState.hasDeferred()) {
                int quorum;
                int liveN = this.nodeState.getLiveNodes().size();
                if (liveN >= (quorum = this.liveQuorum())) {
                    List<Paxos.AcceptEntry> pending = this.nodeState.drainDeferred();
                    log.info("[{}] Replaying {} deferred txns (live={}, quorum={})", new Object[]{this.nodeState.getSelfNodeId(), pending.size(), liveN, quorum});
                    for (Paxos.AcceptEntry e : pending) {
                        try {
                            this.proposeAndCommit(e.getRequest().getClientId(), e.getRequest().getTimestamp(), e.getRequest().getValue().getTransfer().getFrom(), e.getRequest().getValue().getTransfer().getTo(), e.getRequest().getValue().getTransfer().getAmount());
                        }
                        catch (Exception ex) {
                            log.error("[{}] Replay failed for seq={}: {}", new Object[]{this.nodeState.getSelfNodeId(), e.getSequence().getValue(), ex.toString()});
                            this.nodeState.enqueueDeferred(e);
                        }
                    }
                } else {
                    log.debug("[{}] Still waiting quorum (live={}, quorum={}) for deferred replay", new Object[]{this.nodeState.getSelfNodeId(), liveN, quorum});
                }
            }
        } else if (this.nodeState.electionTimeoutExpired(3000L, 2000L)) {
            this.startElection();
        }
    }

    private void startElection() {
        long promised;
        if (this.selfInactiveForSet()) {
            return;
        }
        String canonical = this.canonicalLeaderForSelfShard();
        if (canonical != null && this.nodeState.isNodeLive(canonical) && !canonical.equals(this.nodeState.getSelfNodeId())) {
            log.debug("[{}] Election suppressed; canonical leader {} is live", (Object)this.nodeState.getSelfNodeId(), (Object)canonical);
            return;
        }
        long sincePrepare = System.currentTimeMillis() - this.nodeState.getLastPrepareSeenAtMillis();
        if (sincePrepare <= this.prepareThrottleMillis) {
            return;
        }
        long nextBallot = BallotGenerator.nextBallot(this.selfNodeNumericId());
        if (nextBallot <= (promised = this.nodeState.getHighestBallotSeen())) {
            nextBallot = promised + 1L;
        }
        this.nodeState.updateHighestBallot(nextBallot);
        Paxos.Ballot ballot = Paxos.Ballot.newBuilder().setNumber(nextBallot).setProposer(Paxos.NodeId.newBuilder().setId(this.nodeState.getSelfNodeId())).build();
        int promises = 1;
        for (String peer : this.shardConfiguredMembers()) {
            if (peer.equals(this.nodeState.getSelfNodeId())) continue;
            try {
                Paxos.PromiseReply reply = ((PaxosServiceGrpc.PaxosServiceBlockingStub)this.stub(peer).withDeadlineAfter(this.acceptRpcTimeoutMillis, TimeUnit.MILLISECONDS)).prepare(Paxos.PrepareRequest.newBuilder().setFrom(Paxos.NodeId.newBuilder().setId(this.nodeState.getSelfNodeId())).setBallot(ballot).build());
                if (!reply.getTimerExpired() || reply.getBallot().getNumber() != nextBallot) continue;
                ++promises;
            }
            catch (StatusRuntimeException reply) {
                // empty catch block
            }
        }
        if (promises < this.liveQuorum()) {
            this.nodeState.clearLeader();
            return;
        }
        this.nodeState.setLeaderId(this.nodeState.getSelfNodeId());
        this.nodeState.resetLeaderTraffic();
        ArrayList<Paxos.AcceptEntry> allEntries = new ArrayList<Paxos.AcceptEntry>(this.nodeState.getAcceptedLog());
        for (String peer : this.shardConfiguredMembers()) {
            if (peer.equals(this.nodeState.getSelfNodeId())) continue;
            try {
                Paxos.AcceptLogReply reply = ((PaxosServiceGrpc.PaxosServiceBlockingStub)this.stub(peer).withDeadlineAfter(this.acceptRpcTimeoutMillis, TimeUnit.MILLISECONDS)).getAcceptLog(Paxos.AcceptLogRequest.newBuilder().setFrom(Paxos.NodeId.newBuilder().setId(this.nodeState.getSelfNodeId())).build());
                if (reply == null || reply.getEntriesList().isEmpty()) continue;
                allEntries.addAll(reply.getEntriesList());
            }
            catch (StatusRuntimeException reply) {
                // empty catch block
            }
        }
        List<Paxos.AcceptEntry> merged = this.nodeState.mergeAcceptedLogs(allEntries);
        if (merged.isEmpty()) {
            merged = this.buildEntriesFromDbAsAccepts(this.nodeState.getSelfNodeId(), nextBallot);
        }
        List<Paxos.AcceptEntry> filled = this.nodeState.insertNoOpForGaps(merged, nextBallot, this.nodeState.getSelfNodeId());
        this.nodeState.recordNewView(this.nodeState.getSelfNodeId(), nextBallot, filled);
        if (!filled.isEmpty()) {
            long tip = filled.get(filled.size() - 1).getSequence().getValue();
            this.nodeState.setLeaderLastCommittedHint(tip);
        }
        this.fanoutNewView(nextBallot, filled);
        log.info("[{}] Became leader at ballot {} (entries={})", new Object[]{this.nodeState.getSelfNodeId(), nextBallot, filled.size()});
    }

    private List<Paxos.AcceptEntry> buildEntriesFromDbAsAccepts(String leaderId, long ballotNum) {
        try {
            ArrayList<TransactionBlock> rows = new ArrayList<TransactionBlock>(this.transactionBlockRepository.findAll());
            rows.sort(Comparator.comparingLong(r -> r.getSequence()));
            ArrayList<Paxos.AcceptEntry> out = new ArrayList<Paxos.AcceptEntry>(rows.size());
            for (TransactionBlock r2 : rows) {
                out.add(Paxos.AcceptEntry.newBuilder().setSequence(Paxos.Sequence.newBuilder().setValue(r2.getSequence())).setBallot(Paxos.Ballot.newBuilder().setNumber(ballotNum).setProposer(Paxos.NodeId.newBuilder().setId(leaderId))).setRequest(Paxos.ClientRequest.newBuilder().setClientId(Optional.ofNullable(r2.getClientId()).orElse("db-replay")).setTimestamp(Optional.ofNullable(r2.getClientTsMillis()).orElse(0L)).setValue(Paxos.ClientRequestValue.newBuilder().setTransfer(Paxos.Transfer.newBuilder().setFrom(Optional.ofNullable(r2.getFromAccountId()).orElse("")).setTo(Optional.ofNullable(r2.getToAccountId()).orElse("")).setAmount(Optional.ofNullable(r2.getAmountCents()).orElse(0L))))).build());
            }
            return out;
        }
        catch (Exception e) {
            log.warn("[{}] DB fallback for NEW-VIEW failed: {}", (Object)this.nodeState.getSelfNodeId(), (Object)e.toString());
            return List.of();
        }
    }

    private void fanoutNewView(long ballotNum, List<Paxos.AcceptEntry> entries) {
        Paxos.NewViewRequest.Builder builder = Paxos.NewViewRequest.newBuilder().setFrom(Paxos.NodeId.newBuilder().setId(this.nodeState.getSelfNodeId())).setBallot(Paxos.Ballot.newBuilder().setNumber(ballotNum).setProposer(Paxos.NodeId.newBuilder().setId(this.nodeState.getSelfNodeId())).build());
        if (entries != null && !entries.isEmpty()) {
            builder.addAllEntries(entries);
        }
        Paxos.NewViewRequest req = builder.build();
        for (String peer : this.nodeState.livePeers()) {
            try {
                ((PaxosServiceGrpc.PaxosServiceBlockingStub)this.stub(peer).withDeadlineAfter(this.acceptRpcTimeoutMillis, TimeUnit.MILLISECONDS)).newView(req);
            }
            catch (StatusRuntimeException statusRuntimeException) {
                // empty catch block
            }
        }
    }

    public boolean proposeAndCommit(String clientId, long clientTsMillis, String from, String to, long amount) {
        if (this.nodeState.isForceFailedForSet() || !this.nodeState.isLeader() || this.selfInactiveForSet()) {
            log.warn("[{}] reject proposeAndCommit leader={} forceFailed={} inactive={}", new Object[]{this.nodeState.getSelfNodeId(), this.nodeState.isLeader(), this.nodeState.isForceFailedForSet(), this.selfInactiveForSet()});
            this.setAbortReason("not_leader");
            return false;
        }
        int majority = this.liveQuorum();
        int liveCount = this.shardLiveCount();
        if (liveCount < majority) {
            log.warn("[{}] reject proposeAndCommit due to insufficient live nodes (live={} < quorum={})", new Object[]{this.nodeState.getSelfNodeId(), liveCount, majority});
            this.setAbortReason("no_quorum");
            return false;
        }
        long seq = Math.max(this.nodeState.nextProposalSeq(), this.nodeState.getLastCommittedSeq() + 1L);
        long ballotNum = this.nodeState.getHighestBallotSeen();
        ShardResolver.Shard shard = this.shardResolver.shardForAccount(from);
        String shardName = this.shardResolver.shardName(shard);
        boolean locked = this.lockManager.tryLock(shardName, seq, Set.of(from, to));
        if (!locked) {
            log.warn("[{}] proposeAndCommit lock busy: {} or {} (seq={})", new Object[]{this.nodeState.getSelfNodeId(), from, to, seq});
            this.setAbortReason("lock_busy");
            return false;
        }
        try {
            Long senderBal = this.accountRepo.findByName(from).map(acc -> acc.getBalance()).orElse(null);
            if (senderBal == null || senderBal < amount) {
                log.warn("[{}] reject proposeAndCommit insufficient funds sender={} bal={} needs={} (seq={})", new Object[]{this.nodeState.getSelfNodeId(), from, senderBal, amount, seq});
                this.setAbortReason("insufficient_funds");
                return false;
            }
            Paxos.AcceptEntry entry = Paxos.AcceptEntry.newBuilder().setSequence(Paxos.Sequence.newBuilder().setValue(seq)).setBallot(Paxos.Ballot.newBuilder().setNumber(ballotNum).setProposer(Paxos.NodeId.newBuilder().setId(this.nodeState.getSelfNodeId()))).setRequest(Paxos.ClientRequest.newBuilder().setClientId(clientId).setTimestamp(clientTsMillis).setValue(Paxos.ClientRequestValue.newBuilder().setTransfer(Paxos.Transfer.newBuilder().setFrom(from).setTo(to).setAmount(amount)))).setPhase(Paxos.TxPhase.PHASE_COMMIT).setShard(this.shardResolver.shardName(shard)).build();
            TransactionBlock candidate = TransactionBlock.builder().sequence(seq).fromAccountId(from).toAccountId(to).amountCents(amount).ballot(ballotNum).clientId(clientId).clientTsMillis(clientTsMillis).build();
            this.nodeState.appendAccepted(candidate);
            QuorumResult qr = this.gatherAcceptQuorum(entry);
            if (!qr.quorumReached) {
                log.warn("[{}] Quorum not reached for seq={} (acks={}/{}) \u2192 aborting to clear locks", new Object[]{this.nodeState.getSelfNodeId(), seq, qr.acks, this.nodeState.getLiveNodes().size()});
                // Best-effort abort to release any locks that may have been taken locally or by peers.
                Paxos.AcceptEntry abortEntry = Paxos.AcceptEntry.newBuilder(entry).setPhase(Paxos.TxPhase.PHASE_ABORT).build();
                this.acceptLocalAndPeers(this.shardPeers(shard), abortEntry);
                Paxos.CommitRequest abortReq = Paxos.CommitRequest.newBuilder().setFrom(Paxos.NodeId.newBuilder().setId(this.nodeState.getSelfNodeId())).setEntry(abortEntry).build();
                try {
                    this.commitPhaseService.onCommit(abortReq);
                }
                catch (Exception exception) {
                    // empty catch block
                }
                this.fanoutCommit(abortReq);
                this.setAbortReason("no_quorum");
                return false;
            }
            Paxos.CommitRequest commitReq = Paxos.CommitRequest.newBuilder().setFrom(Paxos.NodeId.newBuilder().setId(this.nodeState.getSelfNodeId())).setEntry(entry).build();
            this.commitPhaseService.onCommit(commitReq);
            this.fanoutCommit(commitReq);
            log.debug("[{}] COMMIT applied locally for seq={} (acks met)", (Object)this.nodeState.getSelfNodeId(), (Object)seq);
            return true;
        }
        catch (Exception e) {
            if (isDuplicateConstraint(e)) {
                log.info("[{}] local commit duplicate (client op or sequence) for seq={} -> treating as success", this.nodeState.getSelfNodeId(), seq);
                return true;
            }
            log.error("[{}] local commit failed for seq={}: {}", new Object[]{this.nodeState.getSelfNodeId(), seq, e.toString()});
            this.setAbortReason("commit_failed");
            return false;
        }
        finally {
            if (locked) {
                this.lockManager.release(shardName, seq);
            }
        }
    }

    public boolean proposeTransaction(String sender, String receiver, long amount) {
        return this.proposeTransaction(sender, receiver, amount, null, 0L);
    }

    public boolean proposeTransaction(String sender, String receiver, long amount, String clientId, long clientTsMillis) {
        this.lastAbortReason = null;
        boolean crossShard;
        String resolvedClientId = clientId == null || clientId.isBlank() ? "client-" + ((int)(System.currentTimeMillis() % 10L) + 1) : clientId;
        long resolvedClientTs = clientTsMillis > 0L ? clientTsMillis : System.nanoTime();
        Optional<TransactionBlock> existing = this.transactionBlockRepository.findByClientIdAndClientTsMillis(resolvedClientId, resolvedClientTs);
        if (existing.isPresent()) {
            TransactionBlock prev = existing.get();
            boolean aborted = prev.getPhase() != null && prev.getPhase().equalsIgnoreCase(Paxos.TxPhase.PHASE_ABORT.name());
            if (prev.getExecutedAt() != null && !aborted) {
                log.info("[{}] Duplicate client op detected clientId={} ts={} -> reusing existing seq={}", new Object[]{this.nodeState.getSelfNodeId(), resolvedClientId, resolvedClientTs, prev.getSequence()});
                return true;
            }
            log.warn("[{}] Duplicate client op detected but not committed yet (seq={}, phase={}, executed={}); rejecting re-proposal", new Object[]{this.nodeState.getSelfNodeId(), prev.getSequence(), prev.getPhase(), prev.getExecutedAt() != null});
            // If the prior attempt already aborted (e.g., participant lock), surface a meaningful abort.
            // Otherwise, signal a retryable prepare failure so the client can retry.
            this.setAbortReason(aborted ? "participant_cluster_record_locked" : "prepare_quorum_failed");
            return false;
        }
        boolean bl = crossShard = this.shardResolver.shardForAccount(sender) != this.shardResolver.shardForAccount(receiver);
        if (crossShard) {
            boolean ok = this.twoPhaseCommit.proposeTwoPhase(resolvedClientId, resolvedClientTs, sender, receiver, amount);
            if (!ok) {
                this.setAbortReason(this.twoPhaseCommit.getLastAbortReason());
            }
            return ok;
        }
        boolean success = this.proposeAndCommit(resolvedClientId, resolvedClientTs, sender, receiver, amount);
        if (!success) {
            log.warn("[{}] proposeTransaction failed for {} -> {} : {}", new Object[]{this.nodeState.getSelfNodeId(), sender, receiver, amount});
            if (this.lastAbortReason == null || this.lastAbortReason.isBlank()) {
                this.setAbortReason("proposal_failed");
            } else {
                log.debug("[{}] keeping existing abortReason={} (skipping proposal_failed override)", this.nodeState.getSelfNodeId(), this.lastAbortReason);
            }
        }
        return success;
    }

    private boolean isDuplicateConstraint(Throwable t) {
        while (t != null) {
            if (t instanceof org.springframework.dao.DataIntegrityViolationException
                    || t instanceof org.springframework.transaction.UnexpectedRollbackException) {
                return true;
            }
            if (t instanceof org.springframework.transaction.TransactionSystemException) {
                Throwable cause = t.getCause();
                if (cause != null && isDuplicateConstraint(cause)) {
                    return true;
                }
            }
            String msg = t.getMessage();
            if (msg != null && msg.toLowerCase().contains("duplicate entry")) {
                return true;
            }
            t = t.getCause();
        }
        return false;
    }

    public String getLast2pcAbortReason() {
        if (this.lastAbortReason != null && !this.lastAbortReason.isBlank()) {
            return this.lastAbortReason;
        }
        return this.twoPhaseCommit.getLastAbortReason();
    }

    private void setAbortReason(String reason) {
        if (reason == null || reason.isBlank()) {
            return;
        }
        if (this.lastAbortReason == null || this.lastAbortReason.isBlank() || "lock_busy".equals(this.lastAbortReason)) {
            this.lastAbortReason = reason;
        }
    }

    private QuorumResult gatherAcceptQuorum(Paxos.AcceptEntry entry) {
        int majority = this.liveQuorum();
        int liveCount = this.shardLiveCount();
        if (liveCount < majority) {
            log.warn("[{}] Accept quorum impossible: live={} < quorum={}", new Object[]{this.nodeState.getSelfNodeId(), liveCount, majority});
            return new QuorumResult(false, 0, 0);
        }
        int attempts = 0;
        while (++attempts <= this.acceptMaxAttempts) {
            int acks = 1;
            for (String peer : this.shardConfiguredMembers()) {
                if (peer.equals(this.nodeState.getSelfNodeId())) continue;
                try {
                    Paxos.AcceptedReply r;
                    if (this.shardResolver.shardForNode(peer) != this.shardResolver.shardForNode(this.nodeState.getSelfNodeId()) || !(r = ((PaxosServiceGrpc.PaxosServiceBlockingStub)this.stub(peer).withDeadlineAfter(this.acceptRpcTimeoutMillis, TimeUnit.MILLISECONDS)).accept(Paxos.AcceptRequest.newBuilder().setFrom(Paxos.NodeId.newBuilder().setId(this.nodeState.getSelfNodeId())).setEntry(entry).build())).getOk()) continue;
                    ++acks;
                }
                catch (StatusRuntimeException statusRuntimeException) {
                    // empty catch block
                }
            }
            if (acks >= majority) {
                return new QuorumResult(true, acks, attempts);
            }
            this.sleepQuietly(this.acceptBaseBackoffMillis + ThreadLocalRandom.current().nextLong(this.acceptJitterMillis + 1L));
        }
        return new QuorumResult(false, 0, this.acceptMaxAttempts);
    }

    private boolean acceptLocalAndPeers(List<String> peers, Paxos.AcceptEntry entry) {
        int majority = peers.size() / 2 + 1;
        int acks = 0;
        int i = 0;
        while (i < peers.size()) {
            int remaining;
            String peer = peers.get(i);
            try {
                if (peer.equals(this.nodeState.getSelfNodeId())) {
                    this.acceptPhaseService.onAccept(Paxos.AcceptRequest.newBuilder().setFrom(Paxos.NodeId.newBuilder().setId(this.nodeState.getSelfNodeId())).setEntry(entry).build());
                    ++acks;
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
            if (acks >= majority || acks + (remaining = peers.size() - i - 1) < majority) break;
            ++i;
        }
        return acks >= majority;
    }

    private void fanoutCommitToPeers(List<String> peers, Paxos.CommitRequest req, boolean skipSelf) {
        for (String peer : peers) {
            if (skipSelf && peer.equals(this.nodeState.getSelfNodeId())) continue;
            try {
                if (peer.equals(this.nodeState.getSelfNodeId())) {
                    this.commitPhaseService.onCommit(req);
                    continue;
                }
                ((PaxosServiceGrpc.PaxosServiceBlockingStub)this.stub(peer).withDeadlineAfter(this.acceptRpcTimeoutMillis, TimeUnit.MILLISECONDS)).commit(req);
            }
            catch (StatusRuntimeException statusRuntimeException) {
                // empty catch block
            }
        }
    }

    private List<String> shardPeers(ShardResolver.Shard shard) {
        return switch (shard) {
            case ShardResolver.Shard.C1 -> List.of("localhost:9091", "localhost:9092", "localhost:9093");
            case ShardResolver.Shard.C2 -> List.of("localhost:9094", "localhost:9095", "localhost:9096");
            case ShardResolver.Shard.C3 -> List.of("localhost:9097", "localhost:9098", "localhost:9099");
            default -> throw new MatchException(null, null);
        };
    }

    private void abortBothShards(long seq, Paxos.AcceptEntry baseEntry, List<String> coordPeers, List<String> partPeers) {
        Paxos.AcceptEntry abortCoord = Paxos.AcceptEntry.newBuilder(baseEntry).setPhase(Paxos.TxPhase.PHASE_ABORT).build();
        Paxos.AcceptEntry abortPart = Paxos.AcceptEntry.newBuilder(abortCoord).setShard(baseEntry.getParticipantShard()).build();
        this.acceptLocalAndPeers(coordPeers, abortCoord);
        this.acceptLocalAndPeers(partPeers, abortPart);
        Paxos.CommitRequest cReqCoord = Paxos.CommitRequest.newBuilder().setFrom(Paxos.NodeId.newBuilder().setId(this.nodeState.getSelfNodeId())).setEntry(abortCoord).build();
        Paxos.CommitRequest cReqPart = Paxos.CommitRequest.newBuilder().setFrom(Paxos.NodeId.newBuilder().setId(this.nodeState.getSelfNodeId())).setEntry(abortPart).build();
        try {
            if (coordPeers.contains(this.nodeState.getSelfNodeId())) {
                this.commitPhaseService.onCommit(cReqCoord);
            }
        }
        catch (Exception exception) {
            // empty catch block
        }
        this.fanoutCommitToPeers(coordPeers, cReqCoord, true);
        this.fanoutCommitToPeers(partPeers, cReqPart, false);
        this.lockManager.release(abortCoord.getShard(), seq);
        this.lockManager.release(abortPart.getShard(), seq);
    }

    private void fanoutCommit(Paxos.CommitRequest commitReq) {
        for (String peer : this.livePeers()) {
            try {
                ((PaxosServiceGrpc.PaxosServiceBlockingStub)this.stub(peer).withDeadlineAfter(this.acceptRpcTimeoutMillis, TimeUnit.MILLISECONDS)).commit(commitReq);
            }
            catch (StatusRuntimeException statusRuntimeException) {
                // empty catch block
            }
        }
    }

    private String canonicalLeaderForSelfShard() {
        if (this.nodeState.getSelfNodeId() == null) {
            return null;
        }
        ShardResolver.Shard shard = this.shardResolver.shardForNode(this.nodeState.getSelfNodeId());
        return switch (shard) {
            case ShardResolver.Shard.C1 -> "localhost:9091";
            case ShardResolver.Shard.C2 -> "localhost:9094";
            case ShardResolver.Shard.C3 -> "localhost:9097";
            default -> throw new MatchException(null, null);
        };
    }

    private void sendHeartbeats() {
        for (String peer : this.livePeers()) {
            try {
                ((PaxosServiceGrpc.PaxosServiceBlockingStub)this.stub(peer).withDeadlineAfter(this.acceptRpcTimeoutMillis, TimeUnit.MILLISECONDS)).heartbeat(Paxos.HeartbeatRequest.newBuilder().setFrom(Paxos.NodeId.newBuilder().setId(this.nodeState.getSelfNodeId())).setBallot(Paxos.Ballot.newBuilder().setNumber(this.nodeState.getHighestBallotSeen()).setProposer(Paxos.NodeId.newBuilder().setId(this.nodeState.getSelfNodeId())).build()).setLastCommitted(this.nodeState.getLastCommittedSeq()).build());
            }
            catch (StatusRuntimeException statusRuntimeException) {
                // empty catch block
            }
        }
    }

    private PaxosServiceGrpc.PaxosServiceBlockingStub stub(String target) {
        ManagedChannel ch = this.channelCache.computeIfAbsent(target, t -> ManagedChannelBuilder.forTarget((String)t).usePlaintext().build());
        return PaxosServiceGrpc.newBlockingStub((Channel)ch);
    }

    @PreDestroy
    public void shutdownAll() {
        this.channelCache.values().forEach(ch -> {
            ch.shutdown();
            try {
                if (!ch.awaitTermination(3L, TimeUnit.SECONDS)) {
                    ch.shutdownNow();
                }
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
    }

    private void sleepQuietly(long ms) {
        try {
            Thread.sleep(ms);
        }
        catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }

    private boolean selfInactiveForSet() {
        return !this.nodeState.isSelfLive() || this.nodeState.isForceFailedForSet() || this.nodeState.areTimersPaused();
    }

    private int selfNodeNumericId() {
        try {
            String id = this.nodeState.getSelfNodeId();
            String[] parts = id.split(":");
            int port = Integer.parseInt(parts[1]);
            int idx = port - 9090;
            if (idx < 0 || idx > 255) {
                idx = Math.floorMod(port, 256);
            }
            return idx;
        }
        catch (Exception e) {
            return 1;
        }
    }

    private static final class QuorumResult {
        final boolean quorumReached;
        final int acks;
        final int attempts;

        QuorumResult(boolean quorumReached, int acks, int attempts) {
            this.quorumReached = quorumReached;
            this.acks = acks;
            this.attempts = attempts;
        }
    }
}
