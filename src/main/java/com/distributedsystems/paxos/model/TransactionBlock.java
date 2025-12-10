package com.distributedsystems.paxos.model;

import jakarta.persistence.*;
import java.time.Instant;
import org.hibernate.annotations.DynamicUpdate;
import lombok.Getter;
import lombok.Setter;

import java.util.Objects;

@Entity
@DynamicUpdate
@Table(
        name = "transaction_block",
        uniqueConstraints = {
                @UniqueConstraint(name = "uk_sequence", columnNames = "sequence"),
                @UniqueConstraint(name = "uk_client_op", columnNames = {"client_id", "client_ts_millis"})
        },
        indexes = {
                @Index(name = "idx_tb_sequence", columnList = "sequence"),
                @Index(name = "idx_tb_client_op", columnList = "client_id, client_ts_millis")
        }
)
@Getter
@Setter
public class TransactionBlock {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, unique = true, updatable = false)
    private Long sequence;

    @Column(name = "client_id", nullable = false, length = 128, updatable = false)
    private String clientId;

    @Column(name = "client_ts_millis", nullable = false, updatable = false)
    private Long clientTsMillis;

    @Column(nullable = false/*, updatable = false*/)
    private Long ballot;

    @Column(name = "amount_cents", updatable = false)
    private Long amountCents;

    @Column(name = "from_account_id", length = 64, updatable = false)
    private String fromAccountId;

    @Column(name = "to_account_id", length = 64, updatable = false)
    private String toAccountId;

    @Column(name = "phase", length = 16)
    private String phase;

    @Column(name = "shard", length = 16)
    private String shard;

    @Column(name = "committed_at", nullable = true)
    private Instant committedAt;

    @Column(name = "executed_at", nullable = true)
    private Instant executedAt;

    @Version
    @Column(name = "version")
    private Long version;

    public boolean isCommitted() { return committedAt != null; }
    public boolean isExecuted() { return executedAt != null; }

    public void markCommitted(Instant when) {
        if (this.committedAt == null) this.committedAt = when;
    }

    public void markExecuted(Instant when) {
        if (this.executedAt == null) this.executedAt = when;
    }

    @Override public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof TransactionBlock that)) return false;
        return Objects.equals(sequence, that.sequence);
    }
    @Override public int hashCode() { return Objects.hash(sequence); }

    public static class Builder {
        private Long sequence;
        private String clientId;
        private Long clientTsMillis;
        private Long ballot;
        private Long amountCents;
        private String fromAccountId;
        private String toAccountId;
        private Instant committedAt;
        private Instant executedAt;
        private String phase;
        private String shard;

        public Builder sequence(Long seq) { this.sequence = seq; return this; }
        public Builder clientId(String c) { this.clientId = c; return this; }
        public Builder clientTsMillis(Long ts) { this.clientTsMillis = ts; return this; }
        public Builder ballot(Long b) { this.ballot = b; return this; }
        public Builder amountCents(Long a) { this.amountCents = a; return this; }
        public Builder fromAccountId(String f) { this.fromAccountId = f; return this; }
        public Builder toAccountId(String t) { this.toAccountId = t; return this; }
        public Builder phase(String p) { this.phase = p; return this; }
        public Builder shard(String s) { this.shard = s; return this; }

        public TransactionBlock build() {
            TransactionBlock tb = new TransactionBlock();
            tb.setSequence(sequence);
            tb.setClientId(clientId);
            tb.setClientTsMillis(clientTsMillis);
            tb.setBallot(ballot);
            tb.setAmountCents(amountCents);
            tb.setFromAccountId(fromAccountId);
            tb.setToAccountId(toAccountId);
            tb.setPhase(phase);
            tb.setShard(shard);
            tb.setCommittedAt(committedAt);
            tb.setExecutedAt(executedAt);
            return tb;
        }
    }

    public static Builder builder() { return new Builder(); }
}
