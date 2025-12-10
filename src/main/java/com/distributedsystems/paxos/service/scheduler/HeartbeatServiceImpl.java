package com.distributedsystems.paxos.service.scheduler;

import com.distributedsystems.paxos.repository.TransactionBlockRepository;
import com.distributedsystems.paxos.model.TransactionBlock;
import com.distributedsystems.paxos.proto.Paxos.*;
import com.distributedsystems.paxos.service.ShardResolver;
import com.distributedsystems.paxos.service.phaseServiceImpl.RecoveryServiceImpl;
import com.distributedsystems.paxos.state.NodeState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Lazy;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Service
@Profile("!client")
public class HeartbeatServiceImpl {
    private static final Logger log = LoggerFactory.getLogger(HeartbeatServiceImpl.class);

    private final NodeState nodeState;
    private final TransactionBlockRepository blocks;
    private final RecoveryServiceImpl catchup;
    private final com.distributedsystems.paxos.service.ShardResolver shardResolver;

    public HeartbeatServiceImpl(NodeState ns,
                                TransactionBlockRepository blocks,
                                @Lazy RecoveryServiceImpl catchup,
                                com.distributedsystems.paxos.service.ShardResolver shardResolver) {
        this.nodeState = ns;
        this.blocks = blocks;
        this.catchup = catchup;
        this.shardResolver = shardResolver;
    }

    public HeartbeatReply onHeartbeat(HeartbeatRequest req) {
        if (!nodeState.isSelfLive() || nodeState.isForceFailedForSet()) {
            return HeartbeatReply.newBuilder()
                    .setFrom(NodeId.newBuilder().setId(nodeState.getSelfNodeId()))
                    .setBallot(Ballot.newBuilder().setNumber(nodeState.getHighestBallotSeen()))
                    .setLastCommitted(nodeState.getLastCommittedSeq())
                    .build();
        }

        final String sender = req.getFrom().getId();

        if (sender != null && !nodeState.isNodeLive(sender)) {
            log.debug("[{}] onHeartbeat: ignoring heartbeat from non-live {}", nodeState.getSelfNodeId(), sender);
            return HeartbeatReply.newBuilder()
                    .setFrom(NodeId.newBuilder().setId(nodeState.getSelfNodeId()))
                    .setBallot(Ballot.newBuilder().setNumber(nodeState.getHighestBallotSeen()))
                    .setLastCommitted(nodeState.getLastCommittedSeq())
                    .build();
        }

        try {
            var selfShard = shardResolver.shardForNode(nodeState.getSelfNodeId());
            var senderShard = shardResolver.shardForNode(sender);
            if (selfShard != senderShard) {
                log.debug("[{}] onHeartbeat: ignoring heartbeat from different shard {} (self={})",
                        nodeState.getSelfNodeId(), senderShard, selfShard);
                return HeartbeatReply.newBuilder()
                        .setFrom(NodeId.newBuilder().setId(nodeState.getSelfNodeId()))
                        .setBallot(Ballot.newBuilder().setNumber(nodeState.getHighestBallotSeen()))
                        .setLastCommitted(nodeState.getLastCommittedSeq())
                        .build();
            }
        } catch (Exception ignored) {
            return HeartbeatReply.newBuilder()
                    .setFrom(NodeId.newBuilder().setId(nodeState.getSelfNodeId()))
                    .setBallot(Ballot.newBuilder().setNumber(nodeState.getHighestBallotSeen()))
                    .setLastCommitted(nodeState.getLastCommittedSeq())
                    .build();
        }

        long incomingBallot = req.getBallot().getNumber();

        if (incomingBallot < nodeState.getHighestBallotSeen()) {

            return HeartbeatReply.newBuilder()
                    .setFrom(NodeId.newBuilder().setId(nodeState.getSelfNodeId()))
                    .setBallot(Ballot.newBuilder().setNumber(nodeState.getHighestBallotSeen()))
                    .setLastCommitted(nodeState.getLastCommittedSeq())
                    .build();
        }


        if (incomingBallot > nodeState.getHighestBallotSeen()) {
            nodeState.updateHighestBallot(incomingBallot);
        }
        nodeState.setLeaderId(sender);
        nodeState.resetLeaderTraffic();

        long leaderTip = req.getLastCommitted();
        nodeState.setLeaderLastCommittedHint(leaderTip);

        if (!nodeState.isLeader()
                && leaderTip > nodeState.getLastCommittedSeq()
                && nodeState.isSelfLive()
                && !nodeState.isForceFailedForSet()) {
            try { catchup.pollOnce(); } catch (Exception ignore) {}
        }

        return HeartbeatReply.newBuilder()
                .setFrom(NodeId.newBuilder().setId(nodeState.getSelfNodeId()))
                .setBallot(Ballot.newBuilder().setNumber(nodeState.getHighestBallotSeen()))
                .setLastCommitted(nodeState.getLastCommittedSeq())
                .build();
    }


    @Transactional(readOnly = true, propagation = Propagation.SUPPORTS)
    public SyncReply onSync(SyncRequest req) {
        if (!nodeState.isSelfLive() || nodeState.isForceFailedForSet()) {
            return SyncReply.newBuilder()
                    .setLeaderLastCommitted(0)
                    .build();
        }

        long fromSeq = Math.max(1, req.getFromSeq());
        long leaderTip = blocks.maxCommittedSeq();
        if (fromSeq > leaderTip) {
            return SyncReply.newBuilder()
                    .setLeaderLastCommitted(leaderTip)
                    .build();
        }

        List<TransactionBlock> rows = blocks.findRangeCommitted(fromSeq, leaderTip);

        SyncReply.Builder out = SyncReply.newBuilder()
                .setLeaderLastCommitted(leaderTip);

        var selfShard = shardResolver.shardForNode(nodeState.getSelfNodeId());
        String selfShardName = shardResolver.shardName(selfShard);

        for (TransactionBlock b : rows) {
            String rowShard = (b.getShard() == null) ? null : b.getShard();
            if (rowShard != null && !rowShard.isBlank() && !rowShard.equalsIgnoreCase(selfShardName)) {
                continue; // do not ship foreign-shard log rows
            }
            String shard = (rowShard == null || rowShard.isBlank()) ? selfShardName : rowShard;
            ClientRequest.Builder cr = ClientRequest.newBuilder()
                    .setClientId(b.getClientId() == null ? "" : b.getClientId())
                    .setTimestamp(b.getClientTsMillis());

            ClientRequestValue.Builder cv = ClientRequestValue.newBuilder();
            if ("noop-client".equals(b.getClientId())) {
                cv.setNoop(true);
            } else {
                cv.setTransfer(Transfer.newBuilder()
                        .setFrom(b.getFromAccountId())
                        .setTo(b.getToAccountId())
                        .setAmount(b.getAmountCents() == null ? 0L : b.getAmountCents()));
            }
            cr.setValue(cv);

            out.addCommitted(
                    AcceptEntry.newBuilder()
                            .setSequence(Sequence.newBuilder().setValue(b.getSequence()))
                            .setBallot(Ballot.newBuilder().setNumber(b.getBallot()))
                            .setRequest(cr)
                            .setPhase(toPhase(b.getPhase()))
                            .setShard(shard == null ? "" : shard)
                            .build()
            );
        }
        return out.build();
    }

    private com.distributedsystems.paxos.proto.Paxos.TxPhase toPhase(String p) {
        if (p == null || p.isBlank()) return com.distributedsystems.paxos.proto.Paxos.TxPhase.PHASE_NONE;
        try {
            return com.distributedsystems.paxos.proto.Paxos.TxPhase.valueOf(p);
        } catch (IllegalArgumentException e) {
            return com.distributedsystems.paxos.proto.Paxos.TxPhase.PHASE_NONE;
        }
    }

}
