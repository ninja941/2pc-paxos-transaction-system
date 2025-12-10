/*
 * Decompiled with CFR 0.152.
 * 
 * Could not load the following classes:
 *  io.grpc.stub.StreamObserver
 *  org.slf4j.Logger
 *  org.slf4j.LoggerFactory
 *  org.springframework.context.annotation.Profile
 *  org.springframework.dao.DataIntegrityViolationException
 *  org.springframework.stereotype.Service
 *  org.springframework.transaction.annotation.Transactional
 */
package com.distributedsystems.paxos.service.phaseServiceImpl;

import com.distributedsystems.paxos.model.CustomerAccount;
import com.distributedsystems.paxos.model.TransactionBlock;
import com.distributedsystems.paxos.model.WriteAheadLog;
import com.distributedsystems.paxos.proto.Paxos;
import com.distributedsystems.paxos.repository.CustomerAccountRepository;
import com.distributedsystems.paxos.repository.TransactionBlockRepository;
import com.distributedsystems.paxos.repository.WriteAheadLogRepository;
import com.distributedsystems.paxos.service.LockManager;
import com.distributedsystems.paxos.service.ShardResolver;
import com.distributedsystems.paxos.state.NodeState;
import io.grpc.stub.StreamObserver;
import java.time.Instant;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.transaction.UnexpectedRollbackException;
import org.springframework.transaction.TransactionSystemException;

@Service
@Profile(value={"!client"})
public class CommitPhaseServiceImpl {
    private static final Logger log = LoggerFactory.getLogger(CommitPhaseServiceImpl.class);
    private final NodeState nodeState;
    private final TransactionBlockRepository transactionBlockRepository;
    private final CustomerAccountRepository customerAccountRepository;
    private final WriteAheadLogRepository walRepository;
    private final LockManager lockManager;
    private final ShardResolver shardResolver;
    private final TransactionTemplate txTemplate;

    public CommitPhaseServiceImpl(NodeState ns, TransactionBlockRepository transactionBlockRepository, CustomerAccountRepository customerAccountRepository, WriteAheadLogRepository walRepository, LockManager lockManager, ShardResolver shardResolver, PlatformTransactionManager txManager) {
        this.nodeState = ns;
        this.transactionBlockRepository = transactionBlockRepository;
        this.customerAccountRepository = customerAccountRepository;
        this.walRepository = walRepository;
        this.lockManager = lockManager;
        this.shardResolver = shardResolver;
        this.txTemplate = new TransactionTemplate(txManager);
    }

    public Paxos.CommitReply onCommit(Paxos.CommitRequest req) {
        boolean treatAsNoop;
        TransactionBlock block = null;
        long seq = req.getEntry().getSequence().getValue();
        Paxos.ClientRequest outerCr = req.getEntry().getRequest();
        String outerClientId = outerCr.getClientId();
        long outerClientTs = outerCr.getTimestamp();
        try {
            if (this.nodeState.isUnavailableForSet()) {
                log.warn("[{}] Dropping COMMIT seq={} while node is unavailable for set", (Object)this.nodeState.getSelfNodeId(), (Object)seq);
                return Paxos.CommitReply.getDefaultInstance();
            }
            Paxos.AcceptEntry entry = req.getEntry();
            long nowMillis = System.currentTimeMillis();
            if (!this.isForSelfShard(entry)) {
                log.debug("[{}] onCommit(seq={}) skipped for shard={} (self={})", new Object[]{this.nodeState.getSelfNodeId(), seq, entry.getShard(), this.shardResolver.shardName(this.shardResolver.shardForNode(this.nodeState.getSelfNodeId()))});
                return this.reply(seq);
            }
            log.debug("[{}] onCommit(seq={}) ENTER phase={}", new Object[]{this.nodeState.getSelfNodeId(), seq, entry.getPhase()});
            if (req.hasFrom()) {
                this.nodeState.setLeaderId(req.getFrom().getId());
                this.nodeState.resetLeaderTraffic();
            }
            Paxos.ClientRequest cr = entry.getRequest();
            String clientId = cr.getClientId();
            long clientTs = cr.getTimestamp();
            boolean hasValue = cr.hasValue();
            boolean hasTransfer = hasValue && cr.getValue().hasTransfer();
            Paxos.Transfer transfer = hasTransfer ? cr.getValue().getTransfer() : null;
            Paxos.TxPhase phase = entry.getPhase();
            block = this.loadBlockForCommit(seq);
            if (block != null && block.getExecutedAt() != null) {
                log.debug("[{}] onCommit(seq={}) already applied (block#{}); skipping re-execution", new Object[]{this.nodeState.getSelfNodeId(), seq, block.getId()});
                this.nodeState.markCommitted(seq, block);
                this.nodeState.executeReady();
                return this.reply(seq);
            }
            if (block == null) {
                block = new TransactionBlock();
                block.setSequence(seq);
            }
            block.setBallot(entry.getBallot().getNumber());
            block.setPhase(entry.getPhase().name());
            String shard = entry.getShard();
            if (shard == null || shard.isBlank()) {
                shard = this.shardResolver.shardName(this.shardResolver.shardForEntry(entry));
            }
            block.setShard(shard == null || shard.isBlank() ? null : shard);
            block.setClientId(clientId);
            block.setClientTsMillis(clientTs);
            if (block.getCommittedAt() == null) {
                block.setCommittedAt(Instant.ofEpochMilli(nowMillis));
            }
            if (phase == Paxos.TxPhase.PHASE_PREPARE && hasTransfer) {
                block.setFromAccountId(transfer.getFrom());
                block.setToAccountId(transfer.getTo());
                block.setAmountCents(transfer.getAmount());
                boolean manageSender = this.managesAccount(transfer.getFrom(), block.getShard());
                boolean manageReceiver = this.managesAccount(transfer.getTo(), block.getShard());
                Long prevFromBalance = manageSender ? this.customerAccountRepository.findByName(transfer.getFrom()).map(CustomerAccount::getBalance).orElse(0L) : null;
                Long prevToBalance = manageReceiver ? this.customerAccountRepository.findByName(transfer.getTo()).map(CustomerAccount::getBalance).orElse(0L) : null;
                boolean walOk = this.recordPrepare(block, transfer, manageSender, manageReceiver, phase, prevFromBalance, prevToBalance);
                if (!walOk) {
                    log.warn("[{}] Unable to append PREPARE WAL for seq {}", (Object)this.nodeState.getSelfNodeId(), (Object)seq);
                }
                this.nodeState.markCommitted(seq, block);
                this.nodeState.executeReady();
                log.debug("[{}] onCommit(seq={}) phase=PREPARE recorded, locks retained", (Object)this.nodeState.getSelfNodeId(), (Object)seq);
                return this.reply(seq);
            }
            if (phase == Paxos.TxPhase.PHASE_ABORT) {
                block.setExecutedAt(Instant.ofEpochMilli(nowMillis));
                this.rollbackAbort(block, seq);
                this.lockManager.release(block.getShard(), seq);
                this.nodeState.markCommitted(seq, block);
                this.nodeState.executeReady();
                log.debug("[{}] onCommit(seq={}) PHASE_ABORT rolled back and released locks", (Object)this.nodeState.getSelfNodeId(), (Object)seq);
                return this.reply(seq);
            }
            if (!hasTransfer) {
                block.setFromAccountId(null);
                block.setToAccountId(null);
                block.setAmountCents(0L);
                block.setExecutedAt(Instant.ofEpochMilli(nowMillis));
                block = this.persistBlockAndDeleteWal(block, seq);
                this.lockManager.release(block.getShard(), seq);
                this.nodeState.markCommitted(seq, block);
                this.nodeState.executeReady();
                log.debug("[{}] onCommit(seq={}) NO-OP executed", (Object)this.nodeState.getSelfNodeId(), (Object)seq);
                return this.reply(seq);
            }
            boolean isNoopClient = "noop-client".equals(clientId);
            boolean bl = treatAsNoop = isNoopClient || !hasTransfer;
            if (hasTransfer && transfer.getAmount() <= 0L) {
                log.warn("[{}] onCommit(seq={}) non-positive amount {}; treating as NO-OP", new Object[]{this.nodeState.getSelfNodeId(), seq, transfer.getAmount()});
                treatAsNoop = true;
            }
            if (block.getExecutedAt() != null) {
                log.debug("[{}] onCommit(seq={}) already executed (block#{}), idempotent return", new Object[]{this.nodeState.getSelfNodeId(), seq, block.getId()});
                this.deleteWal(seq);
                this.nodeState.markCommitted(seq, block);
                this.nodeState.executeReady();
                return this.reply(seq);
            }
            if (treatAsNoop || phase == Paxos.TxPhase.PHASE_ABORT) {
                block.setFromAccountId(null);
                block.setToAccountId(null);
                block.setAmountCents(0L);
                block.setExecutedAt(Instant.ofEpochMilli(nowMillis));
                block = this.persistBlockAndDeleteWal(block, seq);
                log.debug("[{}] onCommit(seq={}) {} committed and executed", new Object[]{this.nodeState.getSelfNodeId(), seq, phase == Paxos.TxPhase.PHASE_ABORT ? "ABORT" : "NO-OP"});
                this.lockManager.release(block.getShard(), seq);
                this.nodeState.markCommitted(seq, block);
                this.nodeState.executeReady();
                return this.reply(seq);
            }
            long amt = transfer.getAmount();
            block.setFromAccountId(transfer.getFrom());
            block.setToAccountId(transfer.getTo());
            block.setAmountCents(amt);
            Optional<CustomerAccount> senderOpt = this.customerAccountRepository.findByName(transfer.getFrom());
            Optional<CustomerAccount> receiverOpt = this.customerAccountRepository.findByName(transfer.getTo());
            boolean manageSender = this.managesAccount(transfer.getFrom(), block.getShard());
            boolean manageReceiver = this.managesAccount(transfer.getTo(), block.getShard());
            if (!manageSender && !manageReceiver) {
                block.setExecutedAt(Instant.ofEpochMilli(nowMillis));
                block = this.persistBlockAndDeleteWal(block, seq);
                this.lockManager.release(block.getShard(), seq);
                this.nodeState.markCommitted(seq, block);
                this.nodeState.executeReady();
                return this.reply(seq);
            }
            CustomerAccount sender = senderOpt.orElse(null);
            CustomerAccount receiver = receiverOpt.orElse(null);
            if (manageSender && sender == null) {
                block.setExecutedAt(Instant.ofEpochMilli(nowMillis));
                block = this.persistBlockAndDeleteWal(block, seq);
                log.warn("[{}] onCommit(seq={}) missing sender {}; treating as NO-OP on this shard", new Object[]{this.nodeState.getSelfNodeId(), seq, transfer.getFrom()});
                this.lockManager.release(block.getShard(), seq);
                this.nodeState.markCommitted(seq, block);
                this.nodeState.executeReady();
                return this.reply(seq);
            }
            if (manageReceiver && receiver == null) {
                block.setExecutedAt(Instant.ofEpochMilli(nowMillis));
                block = this.persistBlockAndDeleteWal(block, seq);
                log.warn("[{}] onCommit(seq={}) missing receiver {}; treating as NO-OP on this shard", new Object[]{this.nodeState.getSelfNodeId(), seq, transfer.getTo()});
                this.lockManager.release(block.getShard(), seq);
                this.nodeState.markCommitted(seq, block);
                this.nodeState.executeReady();
                return this.reply(seq);
            }
            if (manageSender && sender.getBalance() < amt && phase != Paxos.TxPhase.PHASE_PREPARE) {
                block.setExecutedAt(Instant.ofEpochMilli(nowMillis));
                block = this.persistBlockAndDeleteWal(block, seq);
                log.debug("[{}] onCommit(seq={}) INSUFFICIENT FUNDS: {} has {}, needs {}. Recorded failed execution.", new Object[]{this.nodeState.getSelfNodeId(), seq, transfer.getFrom(), sender.getBalance(), amt});
                this.lockManager.release(block.getShard(), seq);
                this.nodeState.markCommitted(seq, block);
                this.nodeState.executeReady();
                return this.reply(seq);
            }
            boolean walSaved = this.applyCommit(block, transfer, sender, receiver, manageSender, manageReceiver, phase, nowMillis);
            Long senderBal = sender == null ? null : sender.getBalance();
            Long receiverBal = receiver == null ? null : receiver.getBalance();
            if (!walSaved) {
                log.warn("[{}] Unable to append WAL for seq {}", (Object)this.nodeState.getSelfNodeId(), (Object)seq);
            }
            log.debug("[{}] onCommit(seq={}) APPLIED {} -> {} : {} (senderBal={}, receiverBal={})", new Object[]{this.nodeState.getSelfNodeId(), seq, transfer.getFrom(), transfer.getTo(), amt, senderBal, receiverBal});
            this.nodeState.markCommitted(seq, block);
            this.nodeState.executeReady();
            this.lockManager.release(block.getShard(), seq);
            log.debug("[{}] onCommit(seq={}) EXIT", (Object)this.nodeState.getSelfNodeId(), (Object)seq);
            return this.reply(seq);
        } catch (Exception e) {
            if (isDuplicateConstraint(e)) {
                TransactionBlock existing = this.transactionBlockRepository.findBySequence(seq)
                        .or(() -> this.transactionBlockRepository.findByClientIdAndClientTsMillis(outerClientId, outerClientTs))
                        .orElse(null);
                if (existing != null && existing.getShard() != null) {
                    this.lockManager.release(existing.getShard(), seq);
                    this.nodeState.markCommitted(seq, existing);
                    this.nodeState.executeReady();
                }
                log.warn("[{}] onCommit(seq={}) duplicate/idempotent replay -> treating as success: {}", new Object[]{this.nodeState.getSelfNodeId(), seq, e.getMessage()});
                return this.reply(seq);
            }
            if (isOptimisticLock(e)) {
                TransactionBlock existing = this.transactionBlockRepository.findBySequence(seq)
                        .or(() -> this.transactionBlockRepository.findByClientIdAndClientTsMillis(outerClientId, outerClientTs))
                        .orElse(null);
                if (existing != null) {
                    this.walRepository.deleteBySequence(seq);
                    if (existing.getShard() != null) {
                        this.lockManager.release(existing.getShard(), seq);
                    }
                    this.nodeState.markCommitted(seq, existing);
                    this.nodeState.executeReady();
                }
                log.warn("[{}] onCommit(seq={}) duplicate/idempotent replay -> treating as success (optimistic lock): {}", new Object[]{this.nodeState.getSelfNodeId(), seq, e.getMessage()});
                return this.reply(seq);
            }
            try {
                if (block != null && block.getShard() != null) {
                    this.lockManager.release(block.getShard(), seq);
                }
            } catch (Exception ignore) { }
            throw e;
        }
    }

    public void commit(Paxos.CommitRequest request, StreamObserver<Paxos.CommitReply> responseObserver) {
        log.debug("[{}] commit() RPC received for seq={} from {}", new Object[]{this.nodeState.getSelfNodeId(), request.getEntry().getSequence().getValue(), request.getFrom().getId()});
        try {
            Paxos.CommitReply reply = this.onCommit(request);
            responseObserver.onNext(reply);
            responseObserver.onCompleted();
        }
        catch (Exception e) {
            log.error("[{}] Commit failed (seq={})", new Object[]{this.nodeState.getSelfNodeId(), request.getEntry().getSequence().getValue(), e});
            responseObserver.onError((Throwable)e);
        }
    }

    private Paxos.CommitReply reply(long seq) {
        return Paxos.CommitReply.newBuilder().setFrom(Paxos.NodeId.newBuilder().setId(this.nodeState.getSelfNodeId())).setCommittedSeq(seq).build();
    }

    TransactionBlock loadBlockForCommit(long seq) {
        return (TransactionBlock)this.txTemplate.execute(status -> this.transactionBlockRepository.findBySequenceForUpdate(seq).orElse(null));
    }

    boolean recordPrepare(TransactionBlock block, Paxos.Transfer transfer, boolean manageSender, boolean manageReceiver, Paxos.TxPhase phase, Long prevFromBalance, Long prevToBalance) {
        try {
            return Boolean.TRUE.equals(this.txTemplate.execute(status -> {
                try {
                    this.transactionBlockRepository.save(block);
                } catch (org.springframework.dao.DataIntegrityViolationException dive) {
                    // Duplicate prepare; load existing block and continue idempotently.
                    TransactionBlock existing = this.transactionBlockRepository.findByClientIdAndClientTsMillis(block.getClientId(), block.getClientTsMillis())
                            .or(() -> this.transactionBlockRepository.findBySequence(block.getSequence()))
                            .orElse(null);
                    if (existing != null) {
                        block.setId(existing.getId());
                    } else {
                        throw dive;
                    }
                }
                WriteAheadLog wal = new WriteAheadLog();
                wal.setSequence(block.getSequence());
                wal.setClientId(block.getClientId());
                wal.setClientTsMillis(block.getClientTsMillis());
                if (manageSender && prevFromBalance != null) {
                    wal.setFromAccountId(transfer.getFrom());
                    wal.setPrevFromBalance(prevFromBalance.longValue());
                }
                if (manageReceiver && prevToBalance != null) {
                    wal.setToAccountId(transfer.getTo());
                    wal.setPrevToBalance(prevToBalance.longValue());
                }
                wal.setPhase(phase.name());
                this.walRepository.save(wal);
                return true;
            }));
        }
        catch (Exception e) {
            if (isDuplicateConstraint(e)) {
                return true;
            }
            return false;
        }
    }

    void rollbackAbort(TransactionBlock block, long seq) {
        this.txTemplate.execute(status -> {
            this.walRepository.findBySequence(seq).ifPresent(wal -> {
                if (wal.getFromAccountId() != null) {
                    this.customerAccountRepository.findByName(wal.getFromAccountId()).ifPresent(sender -> {
                        sender.setBalance(wal.getPrevFromBalance());
                        this.customerAccountRepository.save(sender);
                    });
                }
                if (wal.getToAccountId() != null) {
                    this.customerAccountRepository.findByName(wal.getToAccountId()).ifPresent(receiver -> {
                        receiver.setBalance(wal.getPrevToBalance());
                        this.customerAccountRepository.save(receiver);
                    });
                }
                this.walRepository.deleteBySequence(seq);
            });
            this.transactionBlockRepository.save(block);
            return null;
        });
    }

    TransactionBlock persistBlockAndDeleteWal(TransactionBlock block, long seq) {
        return (TransactionBlock)this.txTemplate.execute(status -> {
            try {
                TransactionBlock saved = (TransactionBlock)this.transactionBlockRepository.save(block);
                this.walRepository.deleteBySequence(seq);
                return saved;
            } catch (org.springframework.dao.DataIntegrityViolationException dive) {
                // Duplicate client op or sequence (idempotent replay) – load existing record and continue.
                status.setRollbackOnly();
                TransactionBlock existing = this.transactionBlockRepository.findByClientIdAndClientTsMillis(block.getClientId(), block.getClientTsMillis())
                        .or(() -> this.transactionBlockRepository.findBySequence(seq))
                        .orElse(null);
                if (existing != null) {
                    this.walRepository.deleteBySequence(seq);
                    return existing;
                }
                throw dive;
            }
            catch (Exception e) {
                if (isDuplicateConstraint(e) || isOptimisticLock(e)) {
                    status.setRollbackOnly();
                    TransactionBlock existing = this.transactionBlockRepository.findByClientIdAndClientTsMillis(block.getClientId(), block.getClientTsMillis())
                            .or(() -> this.transactionBlockRepository.findBySequence(seq))
                            .orElse(null);
                    if (existing != null) {
                        this.walRepository.deleteBySequence(seq);
                        return existing;
                    }
                    return null;
                }
                throw e;
            }
        });
    }

    void deleteWal(long seq) {
        this.txTemplate.execute(status -> {
            this.walRepository.deleteBySequence(seq);
            return null;
        });
    }

    boolean applyCommit(TransactionBlock block, Paxos.Transfer transfer, CustomerAccount sender, CustomerAccount receiver, boolean manageSender, boolean manageReceiver, Paxos.TxPhase phase, long nowMillis) {
        try {
            return Boolean.TRUE.equals(this.txTemplate.execute(status -> {
                WriteAheadLog wal = new WriteAheadLog();
                wal.setSequence(block.getSequence());
                wal.setClientId(block.getClientId());
                wal.setClientTsMillis(block.getClientTsMillis());
                if (manageSender && sender != null) {
                    wal.setFromAccountId(sender.getName());
                    wal.setPrevFromBalance(sender.getBalance());
                    sender.setBalance(sender.getBalance() - transfer.getAmount());
                    this.customerAccountRepository.save(sender);
                    this.nodeState.markAccountChanged(sender.getName());
                }
                if (manageReceiver && receiver != null) {
                    wal.setToAccountId(receiver.getName());
                    wal.setPrevToBalance(receiver.getBalance());
                    receiver.setBalance(receiver.getBalance() + transfer.getAmount());
                    this.customerAccountRepository.save(receiver);
                    this.nodeState.markAccountChanged(receiver.getName());
                }
                wal.setPhase(phase.name());
                this.walRepository.save(wal);
                block.setExecutedAt(Instant.ofEpochMilli(nowMillis));
                try {
                    this.transactionBlockRepository.save(block);
                } catch (org.springframework.dao.DataIntegrityViolationException dive) {
                    // Idempotent replay; swallow duplicate client op or seq.
                    TransactionBlock existing = this.transactionBlockRepository.findByClientIdAndClientTsMillis(block.getClientId(), block.getClientTsMillis())
                            .or(() -> this.transactionBlockRepository.findBySequence(block.getSequence()))
                            .orElse(null);
                    if (existing != null) {
                        block.setId(existing.getId());
                    } else {
                        throw dive;
                    }
                } catch (Exception saveEx) {
                    if (isOptimisticLock(saveEx)) {
                        TransactionBlock existing = this.transactionBlockRepository.findByClientIdAndClientTsMillis(block.getClientId(), block.getClientTsMillis())
                                .or(() -> this.transactionBlockRepository.findBySequence(block.getSequence()))
                                .orElse(null);
                        if (existing != null) {
                            block.setId(existing.getId());
                        } else {
                            throw saveEx;
                        }
                    } else {
                        throw saveEx;
                    }
                }
                this.walRepository.deleteBySequence(block.getSequence());
                return true;
            }));
        }
        catch (Exception e) {
            if (isDuplicateConstraint(e) || isOptimisticLock(e)) {
                return true;
            }
            return false;
        }
    }

    private boolean isDuplicateConstraint(Throwable t) {
        while (t != null) {
            if (t instanceof DataIntegrityViolationException || t instanceof UnexpectedRollbackException) {
                return true;
            }
            if (t instanceof TransactionSystemException) {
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

    private boolean isOptimisticLock(Throwable t) {
        while (t != null) {
            if (t instanceof org.springframework.orm.ObjectOptimisticLockingFailureException
                    || t instanceof jakarta.persistence.OptimisticLockException
                    || t instanceof org.hibernate.StaleObjectStateException) {
                return true;
            }
            t = t.getCause();
        }
        return false;
    }

    private boolean isForSelfShard(Paxos.AcceptEntry entry) {
        ShardResolver.Shard entryShard = this.shardResolver.shardForEntry(entry);
        ShardResolver.Shard selfShard = this.shardResolver.shardForNode(this.nodeState.getSelfNodeId());
        return entryShard == null || entryShard == selfShard;
    }

    private boolean managesAccount(String accountId, String entryShard) {
        if (accountId == null || accountId.isBlank()) {
            return false;
        }
        if (entryShard == null || entryShard.isBlank()) {
            return true;
        }
        String acctShard = this.shardResolver.shardName(this.shardResolver.shardForAccount(accountId));
        return entryShard.equalsIgnoreCase(acctShard);
    }
}
