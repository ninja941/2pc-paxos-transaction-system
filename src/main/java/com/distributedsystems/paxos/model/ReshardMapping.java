package com.distributedsystems.paxos.model;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "reshard_mapping")
public class ReshardMapping {

    @Id
    private Long accountId;

    private String fromShard;

    private String toShard;

    public ReshardMapping() {
    }

    public ReshardMapping(Long accountId, String fromShard, String toShard) {
        this.accountId = accountId;
        this.fromShard = fromShard;
        this.toShard = toShard;
    }

    public Long getAccountId() {
        return accountId;
    }

    public void setAccountId(Long accountId) {
        this.accountId = accountId;
    }

    public String getFromShard() {
        return fromShard;
    }

    public void setFromShard(String fromShard) {
        this.fromShard = fromShard;
    }

    public String getToShard() {
        return toShard;
    }

    public void setToShard(String toShard) {
        this.toShard = toShard;
    }
}
