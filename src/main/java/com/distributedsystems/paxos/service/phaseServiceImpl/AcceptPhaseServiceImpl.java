/*
 * Decompiled with CFR 0.152.
 * 
 * Could not load the following classes:
 *  io.grpc.stub.StreamObserver
 *  jakarta.persistence.EntityManager
 *  jakarta.persistence.PersistenceContext
 *  org.slf4j.Logger
 *  org.slf4j.LoggerFactory
 *  org.springframework.context.annotation.Profile
 *  org.springframework.stereotype.Service
 *  org.springframework.transaction.annotation.Transactional
 */
package com.distributedsystems.paxos.service.phaseServiceImpl;

import com.distributedsystems.paxos.model.TransactionBlock;
import com.distributedsystems.paxos.proto.Paxos;
import com.distributedsystems.paxos.repository.TransactionBlockRepository;
import com.distributedsystems.paxos.service.LockManager;
import com.distributedsystems.paxos.service.ShardResolver;
import com.distributedsystems.paxos.state.NodeState;
import io.grpc.stub.StreamObserver;
import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceContext;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

@Service
@Profile(value={"!client"})
public class AcceptPhaseServiceImpl {
    private static final Logger log = LoggerFactory.getLogger(AcceptPhaseServiceImpl.class);
    private final NodeState ns;
    private final TransactionBlockRepository blockRepo;
    private final LockManager lockManager;
    private final ShardResolver shardResolver;
    private final TransactionTemplate txTemplate;
    @PersistenceContext
    private EntityManager entityManager;

    public AcceptPhaseServiceImpl(NodeState ns, TransactionBlockRepository blockRepo, LockManager lockManager, ShardResolver shardResolver, PlatformTransactionManager txManager) {
        this.ns = ns;
        this.blockRepo = blockRepo;
        this.lockManager = lockManager;
        this.shardResolver = shardResolver;
        this.txTemplate = new TransactionTemplate(txManager);
    }

    public Paxos.AcceptedReply onAccept(Paxos.AcceptRequest req) {
        TransactionBlock existing;
        String fromNode;
        if (this.ns.isUnavailableForSet()) {
            long seq = req.getEntry().getSequence().getValue();
            log.warn("[{}] Dropping ACCEPT seq={} while node is unavailable for set", (Object)this.ns.getSelfNodeId(), (Object)seq);
            return Paxos.AcceptedReply.newBuilder().setOk(false).build();
        }
        Paxos.AcceptEntry e = req.getEntry();
        long seq = e.getSequence().getValue();
        long incomingBallot = e.getBallot().getNumber();
        String string = fromNode = req.hasFrom() ? req.getFrom().getId() : "unknown";
        if (!this.ns.isSelfLive() || this.ns.isForceFailedForSet()) {
            return this.reply(false, e);
        }
        boolean sameShardSender = true;
        try {
            ShardResolver.Shard selfShard = this.shardResolver.shardForNode(this.ns.getSelfNodeId());
            ShardResolver.Shard senderShard = this.shardResolver.shardForNode(fromNode);
            sameShardSender = selfShard == senderShard;
        }
        catch (Exception selfShard) {
            // empty catch block
        }
        if (!this.isForSelfShard(e)) {
            String currentShard = this.shardResolver.shardName(this.shardResolver.shardForNode(this.ns.getSelfNodeId()));
            log.debug("[{}] ACCEPT seq={} skipped for shard={} (self={})", new Object[]{this.ns.getSelfNodeId(), seq, e.getShard(), currentShard});
            return this.reply(true, e);
        }
        long promised = this.ns.getHighestBallotSeen();
        if (sameShardSender && incomingBallot < promised) {
            log.debug("[{}] ACCEPT NACK: stale ballot {} < promised {} (seq={}, from={})", new Object[]{this.ns.getSelfNodeId(), incomingBallot, promised, seq, fromNode});
            Paxos.AcceptEntry preempt = Paxos.AcceptEntry.newBuilder(e).setBallot(Paxos.Ballot.newBuilder().setNumber(promised)).build();
            return Paxos.AcceptedReply.newBuilder().setFrom(Paxos.NodeId.newBuilder().setId(this.ns.getSelfNodeId())).setEntry(preempt).setOk(false).build();
        }
        if (!sameShardSender && incomingBallot < promised) {
            incomingBallot = promised;
        }
        if (fromNode != null && !"unknown".equals(fromNode)) {
            this.ns.setLeaderId(fromNode);
            this.ns.resetLeaderTraffic();
        }
        existing = this.loadExisting(seq);
        if (existing != null && this.entityManager != null && this.entityManager.contains((Object)existing)) {
            this.entityManager.detach((Object)existing);
        }
        if (existing != null) {
            long acceptedBallot;
            long l = acceptedBallot = existing.getBallot() == null ? Long.MIN_VALUE : existing.getBallot();
            if (incomingBallot < acceptedBallot) {
                log.debug("[{}] ACCEPT NACK: ballot {} < acceptedBallot {} for seq={} (from={})", new Object[]{this.ns.getSelfNodeId(), incomingBallot, acceptedBallot, seq, fromNode});
                return this.reply(false, e);
            }
            if (incomingBallot == acceptedBallot) {
                if (this.sameTx(existing, e)) {
                    if (!this.ensureLocked(e, seq, fromNode)) {
                        return this.reply(false, e);
                    }
                    this.ns.updateHighestBallot(incomingBallot);
                    this.mergeInto(existing, e);
                    existing = this.ns.appendAccepted(existing);
                    if (fromNode != null && !"unknown".equals(fromNode)) {
                        this.ns.setLeaderId(fromNode);
                        this.ns.resetLeaderTraffic();
                    }
                    log.debug("[{}] ACCEPT idempotent/phase-update: seq={} ballot={} phase={}", new Object[]{this.ns.getSelfNodeId(), seq, incomingBallot, e.getPhase()});
                    return this.reply(true, e);
                }
                log.warn("[{}] ACCEPT NACK: conflicting tx at same ballot for seq={} ballot={} (from={})", new Object[]{this.ns.getSelfNodeId(), seq, incomingBallot, fromNode});
                return this.reply(false, e);
            }
        }
        if (!this.ensureLocked(e, seq, fromNode)) {
            return this.reply(false, e);
        }
        this.ns.updateHighestBallot(incomingBallot);
        Paxos.ClientRequest cr = e.getRequest();
        TransactionBlock block = new TransactionBlock();
        this.mergeInto(block, e);
        if (cr != null) {
            block.setClientId(cr.getClientId());
            block.setClientTsMillis(cr.getTimestamp());
        }
        if (cr != null && cr.hasValue() && cr.getValue().hasTransfer()) {
            Paxos.Transfer t = cr.getValue().getTransfer();
            block.setFromAccountId(t.getFrom());
            block.setToAccountId(t.getTo());
            block.setAmountCents(t.getAmount());
        } else {
            block.setClientId("noop-client");
            block.setFromAccountId(null);
            block.setToAccountId(null);
            block.setAmountCents(0L);
        }
        block = this.ns.appendAccepted(block);
        if (block == null) {
            log.warn("[{}] ACCEPT appendAccepted returned null for seq={} ballot={} (from={}); treating as idempotent ok", this.ns.getSelfNodeId(), seq, incomingBallot, fromNode);
            if (fromNode != null && !"unknown".equals(fromNode)) {
                this.ns.setLeaderId(fromNode);
                this.ns.resetLeaderTraffic();
            }
            return this.reply(true, e);
        }
        if (fromNode != null && !"unknown".equals(fromNode)) {
            this.ns.setLeaderId(fromNode);
            this.ns.resetLeaderTraffic();
        }
        log.debug("[{}] ACCEPT check ballot={} seq={} phase={} from={}", new Object[]{this.ns.getSelfNodeId(), incomingBallot, seq, block.getPhase(), fromNode});
        return this.reply(true, e);
    }

    public void accept(Paxos.AcceptRequest req, StreamObserver<Paxos.AcceptedReply> responseObserver) {
        try {
            responseObserver.onNext(this.onAccept(req));
            responseObserver.onCompleted();
        }
        catch (Exception ex) {
            log.error("[{}] Error in ACCEPT handler (seq={}): {}", new Object[]{this.ns.getSelfNodeId(), req.getEntry().getSequence().getValue(), ex.toString(), ex});
            responseObserver.onError((Throwable)ex);
        }
    }

    private Paxos.AcceptedReply reply(boolean ok, Paxos.AcceptEntry e) {
        return Paxos.AcceptedReply.newBuilder().setFrom(Paxos.NodeId.newBuilder().setId(this.ns.getSelfNodeId())).setEntry(e).setOk(ok).build();
    }

    private boolean sameTx(TransactionBlock b, Paxos.AcceptEntry e) {
        Paxos.ClientRequest cr = e.getRequest();
        if (cr == null) {
            return false;
        }
        return Objects.equals(b.getClientId(), cr.getClientId()) && Objects.equals(b.getClientTsMillis(), cr.getTimestamp());
    }

    private void mergeInto(TransactionBlock target, Paxos.AcceptEntry e) {
        target.setSequence(e.getSequence().getValue());
        target.setBallot(e.getBallot().getNumber());
        Paxos.TxPhase phase = e.getPhase();
        target.setPhase(phase == null ? Paxos.TxPhase.PHASE_NONE.name() : phase.name());
        String shard = e.getShard();
        if (shard == null || shard.isBlank()) {
            shard = this.shardResolver.shardName(this.shardResolver.shardForEntry(e));
        }
        target.setShard(shard == null || shard.isBlank() ? null : shard);
    }

    private long nz(Long v) {
        return v == null ? 0L : v;
    }

    private boolean hasTransfer(Paxos.AcceptEntry e) {
        return e != null && e.hasRequest() && e.getRequest().hasValue() && e.getRequest().getValue().hasTransfer();
    }

    private Set<String> accountsFor(Paxos.AcceptEntry e) {
        HashSet<String> out = new HashSet<String>();
        try {
            Paxos.Transfer t = e.getRequest().getValue().getTransfer();
            if (!t.getFrom().isBlank()) {
                out.add(t.getFrom());
            }
            if (!t.getTo().isBlank()) {
                out.add(t.getTo());
            }
        }
        catch (Exception exception) {
            // empty catch block
        }
        return out;
    }

    private String shardName(Paxos.AcceptEntry e) {
        String shard = e.getShard();
        if (shard != null && !shard.isBlank()) {
            return shard;
        }
        try {
            Paxos.Transfer t = e.getRequest().getValue().getTransfer();
            return this.shardResolver.shardName(this.shardResolver.shardForAccount(t.getFrom()));
        }
        catch (Exception ex) {
            return "unknown";
        }
    }

    private boolean isForSelfShard(Paxos.AcceptEntry entry) {
        ShardResolver.Shard entryShard = this.shardResolver.shardForEntry(entry);
        ShardResolver.Shard selfShard = this.shardResolver.shardForNode(this.ns.getSelfNodeId());
        return entryShard == null || entryShard == selfShard;
    }

    private boolean ensureLocked(Paxos.AcceptEntry e, long seq, String fromNode) {
        Set<String> accounts;
        if (!this.hasTransfer(e)) {
            return true;
        }
        String shard = this.shardName(e);
        // Clean up any stale locks that should have been released (e.g., after commits/aborts)
        // to prevent stranded locks from blocking progress.
        this.lockManager.sweepLocks(shard, this.ns.getLastExecutedSeq());
        boolean locked = this.lockManager.tryLock(shard, seq, accounts = this.accountsFor(e));
        if (!locked) {
            log.debug("[{}] ACCEPT NACK: lock busy on shard={} accounts={} seq={} from={}", new Object[]{this.ns.getSelfNodeId(), shard, accounts, seq, fromNode});
        } else {
            log.debug("[{}] ACCEPT lock acquired shard={} accounts={} seq={} from={}", new Object[]{this.ns.getSelfNodeId(), shard, accounts, seq, fromNode});
        }
        return locked;
    }

    TransactionBlock loadExisting(long seq) {
        return (TransactionBlock)this.txTemplate.execute(status -> this.blockRepo.findBySequenceForUpdate(seq).orElse(null));
    }
}
