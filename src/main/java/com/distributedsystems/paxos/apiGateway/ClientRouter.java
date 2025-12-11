package com.distributedsystems.paxos.apiGateway;

import com.distributedsystems.paxos.apiGateway.dto.BalanceRequest;
import com.distributedsystems.paxos.apiGateway.dto.BalanceResponse;
import com.distributedsystems.paxos.apiGateway.dto.ClientTransactionRequest;
import com.distributedsystems.paxos.apiGateway.dto.ClientTransactionResponse;
import com.distributedsystems.paxos.service.PerformanceTracker;
import com.distributedsystems.paxos.service.ShardResolver;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.net.URL;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.util.concurrent.ThreadLocalRandom;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class ClientRouter {
    private static final Logger log = LoggerFactory.getLogger(ClientRouter.class);
    private static final int MAX_RETRIES_LOCK_BUSY = 10;
    private static final long INITIAL_BACKOFF_MS = 50L;
    private static final long MAX_BACKOFF_MS = 400L;
    private static final Duration LEADER_REQUEST_TIMEOUT = Duration.ofMillis(800L);
    private static final Duration BROADCAST_REQUEST_TIMEOUT = Duration.ofMillis(600L);
    private final ShardResolver shardResolver;
    private final PerformanceTracker perf;
    private final ObjectMapper mapper = new ObjectMapper();
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(1500L)).build();
    private final List<String> membersFromConfig;
    private volatile Set<String> liveOverride = null;

    public ClientRouter(@Autowired(required=false) ShardResolver shardResolver, @Autowired(required=false) PerformanceTracker perf, @Value(value="${paxos.nodes:}") String membersConfig) {
        this.shardResolver = shardResolver;
        this.perf = perf == null ? new PerformanceTracker() : perf;
        this.membersFromConfig = this.parseMembers(membersConfig);
    }

    public ClientTransactionResponse submitWithRetry(String from, String to, long amount, String clientId, long clientTsMillis, int maxRetries) {
        ClientTransactionRequest req = new ClientTransactionRequest(from, to, amount);
        req.setClientId(clientId);
        // ensure unique timestamp per logical transaction (nanotime to avoid cross-thread collisions)
        long txTs = clientTsMillis > 0 ? clientTsMillis : System.nanoTime();
        req.setClientTsMillis(txTs);
        ShardResolver.Shard shard = this.shardForAccountFallback(from);
        List<String> shardCandidates = this.shardPeers(shard);
        String leader = this.leaderForShard(shard);
        if (!this.nodeListContains(shardCandidates, leader)) {
            leader = !shardCandidates.isEmpty() ? shardCandidates.get(0) : this.pickCoordinatorTarget(from);
        }

        int retries = maxRetries > 0 ? Math.max(maxRetries, 3) : MAX_RETRIES_LOCK_BUSY;
        boolean previousTimedOut = false;
        ClientTransactionResponse lastResponse = ClientTransactionResponse.fail(null, "ABORT: no attempts made");
        long backoff = INITIAL_BACKOFF_MS;

        for (int attempt = 1; attempt <= retries; attempt++) {
            boolean broadcast = previousTimedOut;
            boolean timedOut = false;
            ClientTransactionResponse response = null;
            long start = System.currentTimeMillis();

            if (broadcast) {
                response = this.broadcastToShard(shardCandidates, req);
                if (response == null) {
                    timedOut = true; // broadcast yielded no replies
                }
            } else if (leader != null) {
                try {
                    response = this.trySendToNode(leader, req, LEADER_REQUEST_TIMEOUT);
                }
                catch (HttpTimeoutException | SocketTimeoutException e) {
                    timedOut = true;
                    log.warn("Leader {} timed out on attempt {}", leader, attempt);
                }
                catch (Exception e) {
                    timedOut = true;
                    log.warn("Leader {} request failed on attempt {}: {}", leader, attempt, e.toString());
                }
            } else {
                timedOut = true;
            }

            long elapsed = System.currentTimeMillis() - start;
            boolean hasReply = response != null && !timedOut;
            if (hasReply) {
                this.perf.record(elapsed, response.issuccess());
            }

            if (response != null && response.issuccess()) {
                return response;
            }

            String message = response == null ? null : response.getMessage();
            String normalized = message == null ? "" : message.toLowerCase();
            boolean unavailable = normalized.contains("unavailable");
            boolean participantLocked = normalized.contains("participant_cluster_record_locked");
            if (normalized.contains("insufficient")) {
                return ClientTransactionResponse.fail(leader, "insufficient_funds");
            }
            boolean lockBusy = normalized.contains("lock_busy");
            boolean noQuorum = normalized.contains("no_quorum");
            boolean skip = normalized.contains("skip");
            boolean noReply = !lockBusy && (timedOut || response == null || normalized.contains("timeout") || normalized.contains("no_response") || unavailable);
            boolean notLeader = normalized.contains("not_leader") || normalized.contains("leader");
            if (participantLocked) {
                log.warn("[client] participant cluster lock busy for {}; aborting", txLabel(req));
                return ClientTransactionResponse.fail(leader, "participant_cluster_record_locked");
            }
            if (lockBusy || skip) {
                // Coordinator lock path: retry with backoff.
                log.info("[client] attempt {} for {} received {} – retrying", attempt, txLabel(req), lockBusy ? "LOCK_BUSY" : "SKIP");
                long jitter = ThreadLocalRandom.current().nextLong(Math.max(1L, backoff));
                ClientRouter.sleep(backoff + jitter);
                backoff = Math.min(backoff * 2, MAX_BACKOFF_MS);
                continue;
            }
            if (noQuorum) {
                return ClientTransactionResponse.fail(leader, "no_quorum");
            }
            if (notLeader) {
                log.info("[client] attempt {} for {} not_leader hint; will retry/broadcast", attempt, txLabel(req));
                previousTimedOut = true;
            }
            if (noReply && !lockBusy) {
                log.info("[client] attempt {} for {} timed out/no response – will broadcast next attempt", attempt, txLabel(req));
                if (response == null) {
                    lastResponse = ClientTransactionResponse.fail(leader, "timeout");
                }
                // Give the cluster more time to recover before hammering.
                backoff = Math.min(Math.max(backoff * 2, 1000L), 5000L);
            }

            previousTimedOut = noReply || notLeader;

            if (!noReply && response != null && notBlank(message)) {
                previousTimedOut = false;
            }

            lastResponse = response == null ? lastResponse : response;

            if (attempt < retries) {
                ClientRouter.sleep(backoff);
                backoff = Math.min(backoff * 2, MAX_BACKOFF_MS);
            }
        }

        if (lastResponse != null && "ABORT: no attempts made".equals(lastResponse.getMessage())) {
            lastResponse = ClientTransactionResponse.fail(leader, "timeout");
        }
        String lastMsgLower = lastResponse != null && lastResponse.getMessage() != null ? lastResponse.getMessage().toLowerCase() : "";
        String finalMsg = "ABORT: retries exhausted";
        if (lastResponse != null && notBlank(lastResponse.getMessage())) {
            finalMsg += " (" + (lastMsgLower.contains("duplicate") ? "participant_cluster_record_locked" : lastResponse.getMessage()) + ")";
        }
        if (lastMsgLower.contains("timeout") || lastMsgLower.contains("no_quorum") || lastMsgLower.contains("skip")) {
            log.info("[client] returning SKIP after {} attempts: {}", retries, lastResponse == null ? finalMsg : lastResponse.getMessage());
            return ClientTransactionResponse.skip(lastResponse == null ? leader : lastResponse.getLeaderId(), lastResponse == null ? finalMsg : lastResponse.getMessage());
        }
        log.warn("[client] transaction abort after {} attempts: {}", retries, finalMsg);
        return ClientTransactionResponse.fail(lastResponse == null ? null : lastResponse.getLeaderId(),
                lastMsgLower.contains("duplicate") ? "participant_cluster_record_locked" : finalMsg);
    }

    public BalanceResponse balanceWithRetry(String accountId, int maxRetries) {
        String clientId = "balance-" + String.valueOf(UUID.randomUUID());
        long ts = System.currentTimeMillis();
        BalanceRequest req = new BalanceRequest(accountId, clientId, ts);
        ShardResolver.Shard shard = this.shardForAccountFallback(accountId);
        List<String> shardCandidates = this.shardPeers(shard);
        int idx = 0;
        String target = shardCandidates.isEmpty() ? this.pickCoordinatorTarget(accountId) : shardCandidates.get(idx);
        if (target == null) {
            return BalanceResponse.fail(null, "no_leader_reachable");
        }
        int i = 0;
        while (i < maxRetries) {
            long start = System.currentTimeMillis();
            BalanceResponse r = this.httpPostBalance(target, req);
            long elapsed = System.currentTimeMillis() - start;
            boolean hasReply = r != null;
            if (hasReply) {
                this.perf.record(elapsed, r.isSuccess());
            }
            if (r != null && r.isSuccess()) {
                return r;
            }
            String msg = r == null || r.getMessage() == null ? "" : r.getMessage().toLowerCase();
            boolean retryableLock = msg.contains("lock");
            if (retryableLock) {
                ClientRouter.sleep(120L + 80L * (long)i);
            }
            String hint = r == null ? null : ClientRouter.normalize(r.getLeaderId());
            if (hint != null && !hint.isBlank() && !hint.equals(ClientRouter.normalize(target))) {
                target = hint;
            } else {
                if (!shardCandidates.isEmpty()) {
                    idx = (idx + 1) % shardCandidates.size();
                    target = shardCandidates.get(idx);
                } else {
                    return BalanceResponse.fail(null, "no_leader_reachable");
                }
                ClientRouter.sleep(120L + 80L * (long)i);
            }
            ++i;
        }
        return BalanceResponse.fail(null, "no_leader_reachable");
    }

    private String pickCoordinatorTarget(String fromAccount) {
        ShardResolver.Shard shard = this.shardForAccountFallback(fromAccount);
        if (shard == null) return null;

        if (this.liveOverride != null && !this.liveOverride.isEmpty()) {
            for (String n : this.liveOverride) {
                try {
                    if (this.shardForNodeFallback(n) == shard) return n;
                } catch (Exception ignore) { }
            }
            return null;
        }

        for (String n : this.effectiveLive()) {
            try {
                if (this.shardForNodeFallback(n) == shard) return n;
            } catch (Exception ignore) { }
        }

        for (String n : this.membersFromConfig) {
            if (this.shardForNodeFallback(n) == shard) return n;
        }

        List<String> defaults = this.defaultPeersFor(shard);
        return defaults.isEmpty() ? null : defaults.get(0);
    }

    private List<String> shardPeers(ShardResolver.Shard shard) {
        LinkedHashSet<String> out = new LinkedHashSet<String>();
        if (this.liveOverride != null && !this.liveOverride.isEmpty()) {
            for (String n : this.liveOverride) {
                try {
                    if (this.shardForNodeFallback(n) != shard) continue;
                    out.add(n);
                }
                catch (Exception exception) {
                    // empty catch block
                }
            }
            return new ArrayList<String>(out);
        }
        for (String n : this.effectiveLive()) {
            try {
                if (this.shardForNodeFallback(n) != shard) continue;
                out.add(n);
            }
            catch (Exception exception) {
                // empty catch block
            }
        }
        for (String n : this.membersFromConfig) {
            if (this.shardForNodeFallback(n) != shard) continue;
            out.add(n);
        }
        if (out.isEmpty()) {
            out.addAll(this.defaultPeersFor(shard));
        }
        return new ArrayList<String>(out);
    }

    private String leaderForShard(ShardResolver.Shard shard) {
        for (String g : this.shardPeers(shard)) {
            try {
                String leader = this.httpGet(this.httpBaseForGrpc(g) + "/admin/whois").trim();
                if (leader.isBlank() || this.shardForNodeFallback(leader) != shard) continue;
                return leader;
            }
            catch (Exception exception) {
                // empty catch block
            }
        }
        return null;
    }

    public void failLeader() {
        String leaderGrpc = this.discoverLeaderOrThrow();
        String httpBase = this.httpBaseForGrpc(leaderGrpc);
        this.httpPostNoBody(httpBase + "/admin/lf");
    }

    public void broadcastCsvLiveOverride(Collection<String> grpcNodes) {
        try {
            byte[] body = this.mapper.writeValueAsBytes(grpcNodes);
            for (String member : this.adminTargets()) {
                String url = this.httpBaseForGrpc(member) + "/admin/csv/live";
                this.httpPost(url, body, "application/json");
            }
        }
        catch (Exception e) {
            throw new RuntimeException("serialize live-set failed", e);
        }
    }

    public void broadcastCsvRemoveNode(String grpcNode) {
        try {
            byte[] body = this.mapper.writeValueAsBytes((Object)grpcNode);
            for (String member : this.adminTargets()) {
                String url = this.httpBaseForGrpc(member) + "/admin/csv/remove";
                this.httpPost(url, body, "application/json");
            }
        }
        catch (Exception e) {
            log.warn("broadcastCsvRemoveNode failed: {}", (Object)e.getMessage());
        }
    }

    public void broadcastCsvAddNode(String grpcNode) {
        try {
            byte[] body = this.mapper.writeValueAsBytes((Object)grpcNode);
            for (String member : this.adminTargets()) {
                String url = this.httpBaseForGrpc(member) + "/admin/csv/add";
                this.httpPost(url, body, "application/json");
            }
        }
        catch (Exception e) {
            log.warn("broadcastCsvAddNode failed: {}", (Object)e.getMessage());
        }
    }

    public List<String> allMembers() {
        LinkedHashSet<String> all = new LinkedHashSet<String>();
        if (this.liveOverride != null && !this.liveOverride.isEmpty()) {
            all.addAll(this.liveOverride);
        } else {
            all.addAll(this.membersFromConfig);
        }
        return new ArrayList<String>(all);
    }

    public void overrideLive(Collection<String> live) {
        this.liveOverride = live == null ? null : new LinkedHashSet<String>(live);
    }

    public void clearLiveOverride() {
        this.liveOverride = null;
    }

    public String httpBaseForGrpc(String grpc) {
        return this.httpBaseForGrpc(grpc, true);
    }

    private String httpBaseForGrpc(String grpcHostPort, boolean normalizeHost) {
        if (grpcHostPort.startsWith("http://") || grpcHostPort.startsWith("https://")) {
            return grpcHostPort;
        }
        String[] parts = grpcHostPort.split(":");
        String host = normalizeHost ? ClientRouter.normalizeHost(parts[0]) : parts[0];
        int grpcPort = Integer.parseInt(parts[1]);
        int httpPort = 8081 + (grpcPort - 9091);
        return "http://" + host + ":" + httpPort;
    }

    public String httpGet(String url) {
        return this.httpGet(url, Duration.ofMillis(2500L));
    }

    private String httpGet(String url, Duration timeout) {
        HttpRequest req = HttpRequest.newBuilder(URI.create(url)).timeout(timeout).GET().build();
        try {
            HttpResponse<String> resp = this.http.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            return resp.body();
        }
        catch (Exception e) {
            throw new RuntimeException("GET " + url + " failed", e);
        }
    }

    public void broadcastCsvClearOverride() {
        for (String member : this.adminTargets()) {
            String url = this.httpBaseForGrpc(member) + "/admin/csv/clear";
            this.httpPost(url, new byte[0], "text/plain");
        }
    }

    public void pauseNode(String grpcNode) {
        String url = this.httpBaseForGrpc(grpcNode) + "/admin/pause";
        this.httpPostNoBody(url);
    }

    public void resumeNode(String grpcNode) {
        String url = this.httpBaseForGrpc(grpcNode) + "/admin/resume";
        this.httpPostNoBody(url);
    }

    public void recoverNode(String grpcNode) {
        String url = this.httpBaseForGrpc(grpcNode) + "/admin/recover";
        this.httpPostNoBody(url);
    }

    public void broadcastResume(Collection<String> grpcNodes) {
        for (String member : grpcNodes) {
            String url = this.httpBaseForGrpc(member) + "/admin/resume";
            this.httpPostNoBody(url);
        }
    }

    public void broadcastPauseExcept(Collection<String> liveGrpc) {
        HashSet<String> live = new HashSet<String>(liveGrpc);
        for (String member : this.adminTargets()) {
            if (live.contains(member)) continue;
            String url = this.httpBaseForGrpc(member) + "/admin/pause";
            this.httpPostNoBody(url);
        }
    }

    public void broadcastClearLeader(Collection<String> grpcNodes) {
        for (String g : grpcNodes) {
            String url = this.httpBaseForGrpc(g) + "/admin/clearLeader";
            this.httpPostNoBody(url);
        }
    }

    public void broadcastClearDb() {
        for (String member : this.adminTargets()) {
            String url = this.httpBaseForGrpc(member) + "/admin/clearDB";
            this.httpPostNoBody(url);
        }
    }

    public void broadcastResetDb() {
        for (String member : this.adminTargets()) {
            String url = this.httpBaseForGrpc(member) + "/admin/reset-db";
            this.httpPostNoBody(url);
        }
    }

    public void waitForLeaderInSet(Collection<String> candidateGrpc, long timeoutMs) {
        long deadline = System.currentTimeMillis() + Math.max(1500L, timeoutMs);
        ArrayList<String> bases = new ArrayList<String>();
        for (String g : candidateGrpc) {
            bases.add(this.httpBaseForGrpc(g));
        }
        while (System.currentTimeMillis() < deadline) {
            for (String base : bases) {
                try {
                    String leader = this.httpGet(base + "/admin/whois").trim();
                    if (leader.isBlank() || !candidateGrpc.contains(leader)) continue;
                    return;
                }
                catch (Exception exception) {
                    // empty catch block
                }
            }
            ClientRouter.sleep(200L);
        }
        throw new IllegalStateException("No leader elected in set " + String.valueOf(candidateGrpc) + " within " + timeoutMs + "ms");
    }

    public void broadcastFlush() {
        for (String member : this.allMembers()) {
            String url = this.httpBaseForGrpc(member) + "/admin/flush";
            this.httpPostNoBody(url);
        }
    }

    public String discoverLeaderOrThrow() {
        LinkedHashSet<String> candidates = new LinkedHashSet<String>(this.allMembers());
        for (String peerGrpc : candidates) {
            try {
                String httpBase = this.httpBaseForGrpc(peerGrpc);
                String leader = this.httpGet(httpBase + "/admin/whois").trim();
                if (leader.isEmpty()) continue;
                return leader;
            }
            catch (Exception exception) {
                // empty catch block
            }
        }
        throw new IllegalStateException("Cannot determine current leader; tried=" + String.valueOf(candidates));
    }

    private ClientTransactionResponse trySendToNode(String nodeGrpc, ClientTransactionRequest req, Duration timeout) throws Exception {
        String body;
        String httpBase = this.httpBaseForGrpc(nodeGrpc);
        String url = httpBase + "/api/client/submit";
        String json = this.mapper.writeValueAsString((Object)req);
        HttpRequest httpReq = HttpRequest.newBuilder(URI.create(url)).timeout(timeout).header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(json, StandardCharsets.UTF_8)).build();
        HttpResponse<String> resp = this.http.send(httpReq, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        String string = body = resp.body() == null ? "" : resp.body().trim();
        if (resp.statusCode() / 100 != 2) {
            ClientTransactionResponse r = new ClientTransactionResponse();
            r.setsuccess(false);
            r.setMessage("HTTP " + resp.statusCode() + " from " + url);
            return r;
        }
        try {
            return (ClientTransactionResponse)this.mapper.readValue(body, ClientTransactionResponse.class);
        }
        catch (Exception e) {
            ClientTransactionResponse r = new ClientTransactionResponse();
            r.setsuccess(false);
            r.setMessage("Invalid JSON: " + body);
            return r;
        }
    }

    private ClientTransactionResponse trySendToNode(String nodeGrpc, ClientTransactionRequest req) throws Exception {
        return this.trySendToNode(nodeGrpc, req, Duration.ofMillis(8000L));
    }

    private ClientTransactionResponse broadcastToShard(List<String> shardMembers, ClientTransactionRequest req) {
        if (shardMembers == null || shardMembers.isEmpty()) {
            return null;
        }
        ClientTransactionResponse last = null;
        ClientTransactionResponse success = null;
        boolean sawReply = false;
        Set<String> unique = new LinkedHashSet<>(shardMembers);
        for (String node : unique) {
            try {
                ClientTransactionResponse resp = this.trySendToNode(node, req, BROADCAST_REQUEST_TIMEOUT);
                if (resp == null) {
                    continue;
                }
                sawReply = true;
                if (resp.issuccess()) {
                    success = resp;
                } else {
                    last = resp;
                }
            }
            catch (Exception e) {
                log.warn("broadcast to {} failed: {}", node, e.toString());
            }
        }
        if (success != null) return success;
        if (sawReply) return last;
        return null;
    }

    private BalanceResponse httpPostBalance(String targetGrpc, BalanceRequest req) {
        try {
            String httpBase = this.httpBaseForGrpc(targetGrpc);
            String url = httpBase + "/api/client/balance";
            String json = this.mapper.writeValueAsString((Object)req);
            HttpRequest httpReq = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofMillis(4000L)).header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(json, StandardCharsets.UTF_8)).build();
            HttpResponse<String> resp = this.http.send(httpReq, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (resp.statusCode() / 100 != 2) {
                return BalanceResponse.fail(targetGrpc, "HTTP " + resp.statusCode());
            }
            return (BalanceResponse)this.mapper.readValue(resp.body(), BalanceResponse.class);
        }
        catch (Exception e) {
            log.warn("balance request to {} failed: {}", targetGrpc, e.toString());
            return null;
        }
    }

    private List<String> parseMembers(String cfg) {
        if (cfg == null || cfg.isBlank()) {
            return List.of("localhost:9091", "localhost:9092", "localhost:9093", "localhost:9094", "localhost:9095", "localhost:9096", "localhost:9097", "localhost:9098", "localhost:9099");
        }
        LinkedHashSet<String> set = new LinkedHashSet<String>();
        String[] stringArray = cfg.split(",");
        int n = stringArray.length;
        int n2 = 0;
        while (n2 < n) {
            String p = stringArray[n2];
            String t = p.trim();
            if (!t.isEmpty()) {
                set.add(t);
            }
            ++n2;
        }
        return List.copyOf(set);
    }

    private static List<String> safeList(List<String> in) {
        return in == null ? Collections.emptyList() : in;
    }

    private static boolean notBlank(String s) {
        return s != null && !s.isBlank();
    }

    private static String normalize(String hostPort) {
        String[] parts;
        if (hostPort == null || hostPort.isBlank()) {
            return null;
        }
        if (hostPort.startsWith("http://") || hostPort.startsWith("https://")) {
            try {
                URL url = new URL(hostPort);
                return url.getHost() + ":" + url.getPort();
            }
            catch (Exception url) {
                // empty catch block
            }
        }
        if ((parts = hostPort.trim().split(":")).length != 2) {
            return hostPort.trim();
        }
        String host = parts[0].replace("[0:0:0:0:0:0:0:1]", "localhost").replace("::1", "localhost").replace("127.0.0.1", "localhost").trim();
        return host + ":" + parts[1].trim();
    }

    private static String normalizeHost(String host) {
        if (host == null) {
            return "localhost";
        }
        return host.replace("[0:0:0:0:0:0:0:1]", "localhost").replace("::1", "localhost").replace("127.0.0.1", "localhost").trim();
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        }
        catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }

    private Collection<String> adminTargets() {
        return this.membersFromConfig;
    }

    private Collection<String> effectiveLive() {
        if (this.liveOverride != null && !this.liveOverride.isEmpty()) {
            return this.liveOverride;
        }
        return this.membersFromConfig;
    }

    private boolean nodeListContains(List<String> nodes, String target) {
        if (target == null || target.isBlank()) {
            return false;
        }
        for (String node : safeList(nodes)) {
            if (ClientRouter.normalize(node).equals(ClientRouter.normalize(target))) {
                return true;
            }
        }
        return false;
    }

    private String txLabel(ClientTransactionRequest req) {
        if (req == null) {
            return "TX unknown";
        }
        return String.format("TX (%s, %s, %d)", req.getFrom(), req.getTo(), req.getAmount());
    }

    private void httpPostNoBody(String url) {
        HttpRequest req = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofMillis(3000L)).POST(HttpRequest.BodyPublishers.noBody()).build();
        try {
            this.http.send(req, HttpResponse.BodyHandlers.discarding());
        }
        catch (Exception e) {
            log.warn("POST {} failed: {}", (Object)url, (Object)e.getMessage());
        }
    }

    public void httpPost(String url, byte[] body, String contentType) {
        HttpRequest req = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofMillis(4000L)).header("Content-Type", contentType).POST(HttpRequest.BodyPublishers.ofByteArray(body)).build();
        try {
            this.http.send(req, HttpResponse.BodyHandlers.discarding());
        }
        catch (Exception e) {
            log.warn("POST {} failed: {}", (Object)url, (Object)e.getMessage());
        }
    }

    public void httpDelete(String url) {
        HttpRequest req = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofMillis(3000L)).DELETE().build();
        try {
            this.http.send(req, HttpResponse.BodyHandlers.discarding());
        }
        catch (Exception e) {
            log.warn("DELETE {} failed: {}", (Object)url, (Object)e.getMessage());
        }
    }

    private ShardResolver.Shard shardForAccountFallback(String accountId) {
        if (this.shardResolver != null) {
            try {
                return this.shardResolver.shardForAccount(accountId);
            }
            catch (Exception exception) {
                // empty catch block
            }
        }
        try {
            long id = Long.parseLong(accountId);
            if (id >= 1L && id <= 3000L) {
                return ShardResolver.Shard.C1;
            }
            if (id >= 3001L && id <= 6000L) {
                return ShardResolver.Shard.C2;
            }
            return ShardResolver.Shard.C3;
        }
        catch (Exception e) {
            return ShardResolver.Shard.C1;
        }
    }

    private ShardResolver.Shard shardForNodeFallback(String nodeId) {
        if (this.shardResolver != null) {
            try {
                return this.shardResolver.shardForNode(nodeId);
            }
            catch (Exception exception) {
                // empty catch block
            }
        }
        if (nodeId == null) {
            return ShardResolver.Shard.C1;
        }
        if (nodeId.contains("9091") || nodeId.contains("9092") || nodeId.contains("9093")) {
            return ShardResolver.Shard.C1;
        }
        if (nodeId.contains("9094") || nodeId.contains("9095") || nodeId.contains("9096")) {
            return ShardResolver.Shard.C2;
        }
        return ShardResolver.Shard.C3;
    }

    private List<String> defaultPeersFor(ShardResolver.Shard s) {
        return switch (s) {
            case ShardResolver.Shard.C1 -> List.of("localhost:9091", "localhost:9092", "localhost:9093");
            case ShardResolver.Shard.C2 -> List.of("localhost:9094", "localhost:9095", "localhost:9096");
            case ShardResolver.Shard.C3 -> List.of("localhost:9097", "localhost:9098", "localhost:9099");
            default -> throw new MatchException(null, null);
        };
    }
}
