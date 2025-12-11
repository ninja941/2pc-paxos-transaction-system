package com.distributedsystems.paxos.service;

import com.distributedsystems.paxos.proto.Paxos.AcceptRequest;
import com.distributedsystems.paxos.proto.Paxos.AcceptedReply;
import com.distributedsystems.paxos.proto.Paxos.CommitReply;
import com.distributedsystems.paxos.proto.Paxos.CommitRequest;
import com.distributedsystems.paxos.proto.Paxos.HeartbeatReply;
import com.distributedsystems.paxos.proto.Paxos.HeartbeatRequest;
import com.distributedsystems.paxos.proto.Paxos.NewViewReply;
import com.distributedsystems.paxos.proto.Paxos.NewViewRequest;
import com.distributedsystems.paxos.proto.Paxos.AcceptLogRequest;
import com.distributedsystems.paxos.proto.Paxos.AcceptLogReply;
import com.distributedsystems.paxos.proto.Paxos.PrepareRequest;
import com.distributedsystems.paxos.proto.Paxos.PromiseReply;
import com.distributedsystems.paxos.proto.Paxos.SyncReply;
import com.distributedsystems.paxos.proto.Paxos.SyncRequest;
import com.distributedsystems.paxos.proto.PaxosServiceGrpc;

import com.distributedsystems.paxos.service.phaseServiceImpl.AcceptPhaseServiceImpl;
import com.distributedsystems.paxos.service.phaseServiceImpl.CommitPhaseServiceImpl;
import com.distributedsystems.paxos.service.scheduler.HeartbeatServiceImpl;
import com.distributedsystems.paxos.service.phaseServiceImpl.NewViewPhaseServiceImpl;
import com.distributedsystems.paxos.service.phaseServiceImpl.PreparePhaseServiceImpl;

import com.distributedsystems.paxos.state.NodeState;
import io.grpc.stub.StreamObserver;
import net.devh.boot.grpc.server.service.GrpcService;
import org.springframework.context.annotation.Profile;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@GrpcService
@Profile("!client")
public class PaxosPhaseServiceImpl extends PaxosServiceGrpc.PaxosServiceImplBase {

    private static final Logger log = LoggerFactory.getLogger(PaxosPhaseServiceImpl.class);

    private final NodeState nodeState;
    private final PreparePhaseServiceImpl prepare;
    private final NewViewPhaseServiceImpl newView;
    private final AcceptPhaseServiceImpl accept;
    private final CommitPhaseServiceImpl commit;
    private final HeartbeatServiceImpl heartbeat;
    private final com.distributedsystems.paxos.service.Participant2pcService participant2pcService;

    public PaxosPhaseServiceImpl(
            NodeState nodeState,
            PreparePhaseServiceImpl prepare,
            NewViewPhaseServiceImpl newView,
            AcceptPhaseServiceImpl accept,
            CommitPhaseServiceImpl commit,
            HeartbeatServiceImpl heartbeat,
            com.distributedsystems.paxos.service.Participant2pcService participant2pcService
    ) {
        this.nodeState = nodeState;
        this.prepare = prepare;
        this.newView = newView;
        this.accept = accept;
        this.commit = commit;
        this.heartbeat = heartbeat;
        this.participant2pcService = participant2pcService;
    }

    @Override
    public void prepare(PrepareRequest request, StreamObserver<PromiseReply> responseObserver) {
        if (nodeState.isUnavailableForSet()) {
            log.warn("[{}] Dropping prepare RPC while node is unavailable for set", nodeState.getSelfNodeId());
            responseObserver.onNext(PromiseReply.getDefaultInstance());
            responseObserver.onCompleted();
            return;
        }
        try {
            responseObserver.onNext(prepare.onPrepare(request));
            responseObserver.onCompleted();
        } catch (Exception e) {
            log.error("[{}] prepare() failed", nodeState.getSelfNodeId(), e);
            responseObserver.onError(e);
        }
    }

    @Override
    public void newView(NewViewRequest request, StreamObserver<NewViewReply> responseObserver) {
        if (nodeState.isUnavailableForSet()) {
            log.warn("[{}] Dropping newView RPC while node is unavailable for set", nodeState.getSelfNodeId());
            responseObserver.onNext(NewViewReply.getDefaultInstance());
            responseObserver.onCompleted();
            return;
        }
        try {
            responseObserver.onNext(newView.onNewView(request));
            responseObserver.onCompleted();
        } catch (Exception e) {
            log.error("[{}] newView() failed", nodeState.getSelfNodeId(), e);
            responseObserver.onError(e);
        }
    }

    @Override
    public void accept(AcceptRequest request, StreamObserver<AcceptedReply> responseObserver) {
        if (nodeState.isUnavailableForSet()) {
            log.warn("[{}] Dropping accept RPC while node is unavailable for set", nodeState.getSelfNodeId());
            responseObserver.onNext(AcceptedReply.getDefaultInstance());
            responseObserver.onCompleted();
            return;
        }
        try {
            responseObserver.onNext(accept.onAccept(request));
            responseObserver.onCompleted();
        } catch (Exception e) {
            log.error("[{}] accept() failed", nodeState.getSelfNodeId(), e);
            responseObserver.onError(e);
        }
    }

    @Override
    public void commit(CommitRequest request, StreamObserver<CommitReply> responseObserver) {
        if (nodeState.isUnavailableForSet()) {
            log.warn("[{}] Dropping commit RPC while node is unavailable for set", nodeState.getSelfNodeId());
            responseObserver.onNext(CommitReply.getDefaultInstance());
            responseObserver.onCompleted();
            return;
        }
        try {
            responseObserver.onNext(commit.onCommit(request));
            responseObserver.onCompleted();
        } catch (Exception e) {
            log.error("[{}] commit() failed", nodeState.getSelfNodeId(), e);
            responseObserver.onError(e);
        }
    }

    @Override
    public void heartbeat(HeartbeatRequest request, StreamObserver<HeartbeatReply> responseObserver) {
        if (nodeState.isUnavailableForSet()) {
            log.warn("[{}] Dropping heartbeat RPC while node is unavailable for set", nodeState.getSelfNodeId());
            responseObserver.onNext(HeartbeatReply.getDefaultInstance());
            responseObserver.onCompleted();
            return;
        }
        try {
            responseObserver.onNext(heartbeat.onHeartbeat(request));
            responseObserver.onCompleted();
        } catch (Exception e) {
            log.error("[{}] heartbeat() failed", nodeState.getSelfNodeId(), e);
            responseObserver.onError(e);
        }
    }

    @Override
    public void sync(SyncRequest request, StreamObserver<SyncReply> responseObserver) {
        if (nodeState.isUnavailableForSet()) {
            log.warn("[{}] Dropping sync RPC while node is unavailable for set", nodeState.getSelfNodeId());
            responseObserver.onNext(SyncReply.getDefaultInstance());
            responseObserver.onCompleted();
            return;
        }
        try {
            responseObserver.onNext(heartbeat.onSync(request));
            responseObserver.onCompleted();
        } catch (Exception e) {
            log.error("[{}] sync() failed", nodeState.getSelfNodeId(), e);
            responseObserver.onError(e);
        }
    }

    @Override
    public void getAcceptLog(AcceptLogRequest request, StreamObserver<AcceptLogReply> responseObserver) {
        if (nodeState.isUnavailableForSet()) {
            log.warn("[{}] Dropping getAcceptLog RPC while node is unavailable for set", nodeState.getSelfNodeId());
            responseObserver.onNext(AcceptLogReply.getDefaultInstance());
            responseObserver.onCompleted();
            return;
        }
        try {
            var entries = nodeState.getAcceptedLog();
            AcceptLogReply reply = AcceptLogReply.newBuilder()
                    .addAllEntries(entries)
                    .build();
            responseObserver.onNext(reply);
            responseObserver.onCompleted();
        } catch (Exception e) {
            log.error("[{}] getAcceptLog() failed", nodeState.getSelfNodeId(), e);
            responseObserver.onError(e);
        }
    }

    @Override
    public void twoPcPrepare(com.distributedsystems.paxos.proto.Paxos.TwoPcRequest request,
                             StreamObserver<com.distributedsystems.paxos.proto.Paxos.TwoPcReply> responseObserver) {
        if (nodeState.isUnavailableForSet()) {
            log.warn("[{}] Dropping twoPcPrepare RPC while node is unavailable for set", nodeState.getSelfNodeId());
            responseObserver.onNext(com.distributedsystems.paxos.proto.Paxos.TwoPcReply.getDefaultInstance());
            responseObserver.onCompleted();
            return;
        }
        boolean ok = participant2pcService.onPrepareFromCoordinator(request.getRequest(), request.getShard());
        responseObserver.onNext(com.distributedsystems.paxos.proto.Paxos.TwoPcReply.newBuilder().setOk(ok).build());
        responseObserver.onCompleted();
    }

    @Override
    public void twoPcOutcome(com.distributedsystems.paxos.proto.Paxos.TwoPcRequest request,
                             StreamObserver<com.distributedsystems.paxos.proto.Paxos.TwoPcReply> responseObserver) {
        if (nodeState.isUnavailableForSet()) {
            log.warn("[{}] Dropping twoPcOutcome RPC while node is unavailable for set", nodeState.getSelfNodeId());
            responseObserver.onNext(com.distributedsystems.paxos.proto.Paxos.TwoPcReply.getDefaultInstance());
            responseObserver.onCompleted();
            return;
        }
        boolean ok = participant2pcService.onOutcomeFromCoordinator(
                request.getRequest(),
                request.getShard(),
                request.getPhase().isBlank() ? com.distributedsystems.paxos.proto.Paxos.TxPhase.PHASE_ABORT
                        : com.distributedsystems.paxos.proto.Paxos.TxPhase.valueOf(request.getPhase()));
        responseObserver.onNext(com.distributedsystems.paxos.proto.Paxos.TwoPcReply.newBuilder().setOk(ok).build());
        responseObserver.onCompleted();
    }
}
