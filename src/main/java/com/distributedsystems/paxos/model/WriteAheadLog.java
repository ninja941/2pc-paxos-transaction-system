package com.distributedsystems.paxos.model;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.Setter;
import org.hibernate.annotations.CreationTimestamp;

import java.time.Instant;

@Entity
@Table(
        name = "write_ahead_log",
        indexes = {
                @Index(name = "idx_wal_seq", columnList = "sequence"),
                @Index(name = "idx_wal_client", columnList = "client_id, client_ts_millis")
        }
)
@Getter
@Setter
public class WriteAheadLog {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "sequence")
    private Long sequence;

    @Column(name = "client_id", length = 128)
    private String clientId;

    @Column(name = "client_ts_millis")
    private Long clientTsMillis;

    @Column(name = "from_account_id", length = 64)
    private String fromAccountId;

    @Column(name = "to_account_id", length = 64)
    private String toAccountId;

    @Column(name = "prev_from_balance")
    private Long prevFromBalance;

    @Column(name = "prev_to_balance")
    private Long prevToBalance;

    @Column(name = "phase", length = 16)
    private String phase;

    @CreationTimestamp
    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;
}
