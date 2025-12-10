package com.distributedsystems.paxos.controller;

import com.distributedsystems.paxos.model.CustomerAccount;
import com.distributedsystems.paxos.model.TransactionBlock;
import com.distributedsystems.paxos.model.WriteAheadLog;
import com.distributedsystems.paxos.repository.CustomerAccountRepository;
import com.distributedsystems.paxos.repository.TransactionBlockRepository;
import com.distributedsystems.paxos.proto.Paxos;
import com.distributedsystems.paxos.service.phaseServiceImpl.LeaderElectionImpl;
import com.distributedsystems.paxos.state.NodeState;
import com.distributedsystems.paxos.csvStimulatorService.CSVScenarioService;
import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Profile;
import org.springframework.web.bind.annotation.*;

import java.util.*;
import java.util.Comparator;

@RestController
@RequiredArgsConstructor
@RequestMapping("/api")
@Profile("!client")
public class TestSetController {

    private final CSVScenarioService csvService;
    private final CustomerAccountRepository accountRepo;
    private final TransactionBlockRepository txRepo;
    private final NodeState nodeState;
    private final LeaderElectionImpl leader;
    private final com.distributedsystems.paxos.repository.WriteAheadLogRepository walRepo;
    private static final List<String> PRINT_COLUMNS = List.of("id","name","balance");
    private static final long DEFAULT_SEED_BALANCE = 10L;


    @PostMapping("/runCSV")
    public String runCsv(@RequestBody String csvContent) {
        csvService.runCsvScenario(csvContent);
        return "CSV scenario started. Check logs for execution.";
    }


    @GetMapping("/printDB")
    public List<Map<String, Object>> printDB() {
        List<Map<String, Object>> out = new ArrayList<>();
        for (CustomerAccount a : accountRepo.findAll()) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("id", a.getId());
            row.put("name", a.getName());
            row.put("balance", a.getBalance());
            out.add(row);
        }
        return out;
    }

    @GetMapping("/printDBChanged")
    public List<Map<String, Object>> printDbChanged() {
        List<Map<String, Object>> out = new ArrayList<>();
        List<Long> changedIds = new ArrayList<>(nodeState.snapshotChangedAccounts());
        Collections.sort(changedIds);
        for (Long id : changedIds) {
            this.accountRepo.findById(id).ifPresent(acc -> {
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("id", acc.getId());
                row.put("name", acc.getName());
                row.put("balance", acc.getBalance());
                out.add(row);
            });
        }
        return out;
    }

    @GetMapping("/printBalance/{id}")
    public Map<String, Object> printBalance(@PathVariable("id") Long id) {
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("node", nodeState.getSelfNodeId());
        r.put("id", id);
        accountRepo.findById(id).ifPresentOrElse(acc -> {
            r.put("name", acc.getName());
            r.put("balance", acc.getBalance());
        }, () -> r.put("error", "not_found"));
        return r;
    }

    @GetMapping("/printLog")
    public List<Map<String, Object>> printLog() {
        List<Map<String, Object>> out = new ArrayList<>();
        for (TransactionBlock t : txRepo.findAllByOrderBySequenceAsc()) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("seq", t.getSequence());
            row.put("from", t.getFromAccountId());
            row.put("to", t.getToAccountId());
            row.put("amount", t.getAmountCents());
            row.put("phase", t.getPhase());
            row.put("shard", t.getShard());
            row.put("committedAt", t.getCommittedAt());
            row.put("executedAt", t.getExecutedAt());
            out.add(row);
        }
        return out;
    }

    @GetMapping("/status")
    public Map<String, Object> status() {
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("self", nodeState.getSelfNodeId());
        r.put("leader", nodeState.getLeaderId());
        r.put("highestBallotSeen", nodeState.getHighestBallotSeen());
        r.put("lastCommittedSeq", nodeState.getLastCommittedSeq());
        return r;
    }

    @GetMapping("/printWal")
    public List<WriteAheadLog> printWal() {
        return walRepo.findAllByOrderByCreatedAtAsc();
    }

    @GetMapping("/printStatus/{seq}")
    public String printStatusLocal(@PathVariable long seq) {
        var opt = txRepo.findBySequence(seq);
        String s = opt.map(tb -> (tb.getExecutedAt()!=null) ? "E"
                        : (tb.getCommittedAt()!=null) ? "C"
                        : (tb.getBallot()!=null) ? "A" : "X")
                .orElse("X");
        return "Node " + nodeState.getSelfNodeId() + " → seq " + seq + " : " + s;
    }
    @GetMapping("/view")
    public String printView() {
        StringBuilder sb = new StringBuilder();
        sb.append("=== NEW-VIEW history @ ")
                .append(nodeState.getSelfNodeId())
                .append(" ===\n\n");

        List<Map<String,Object>> history = nodeState.getNewViewHistory();
        if (history.isEmpty()) {
            // Fallback: synthesize a view snapshot from committed blocks so the endpoint is never blank.
            List<TransactionBlock> rows = new ArrayList<>(txRepo.findAll());
            rows.sort(Comparator.comparingLong(TransactionBlock::getSequence));
            List<Long> seqs = new ArrayList<>();
            for (TransactionBlock r : rows) seqs.add(r.getSequence());
            sb.append(String.format("Time: %s | Leader: %s | Ballot: %d | Entries: %d | SeqList: %s\n",
                    new java.util.Date().toString(),
                    nodeState.getLeaderId(),
                    nodeState.getHighestBallotSeen(),
                    rows.size(),
                    seqs));
            for (TransactionBlock r : rows) {
                sb.append(String.format("  seq=%d  %s→%s  amt=%d  client=%s  ts=%d\n",
                        r.getSequence(),
                        Optional.ofNullable(r.getFromAccountId()).orElse(""),
                        Optional.ofNullable(r.getToAccountId()).orElse(""),
                        Optional.ofNullable(r.getAmountCents()).orElse(0L),
                        Optional.ofNullable(r.getClientId()).orElse(""),
                        Optional.ofNullable(r.getClientTsMillis()).orElse(0L)));
            }
            sb.append("\n");
            return sb.toString();
        }

        for (var v : history) {
            String ts = new java.util.Date((Long) v.get("ts")).toString();
            sb.append(String.format("Time: %s | Leader: %s | Ballot: %s | Entries: %s | SeqList: %s\n",
                    ts, v.get("leader"), v.get("ballot"), v.get("entries"), v.get("seqs")));

            @SuppressWarnings("unchecked")
            var entries = (List<Paxos.AcceptEntry>) v.get("entryList");
            if (entries != null) {
                for (var e : entries) {
                    var t = e.getRequest().getValue().getTransfer();
                    sb.append(String.format("  seq=%d  %s→%s  amt=%d  client=%s  ts=%d\n",
                            e.getSequence().getValue(),
                            t.getFrom(), t.getTo(),
                            t.getAmount(),
                            e.getRequest().getClientId(),
                            e.getRequest().getTimestamp()));
                }
            }
            sb.append("\n");
        }

        return sb.toString();
    }

}
