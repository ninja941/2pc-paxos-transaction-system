package com.distributedsystems.paxos.apiGateway.dto;

import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@NoArgsConstructor
public class BalanceRequest {
    public BalanceRequest(String accountId, String clientId, Long clientTsMillis) {
        this.accountId = accountId;
        this.clientId = clientId;
        this.clientTsMillis = clientTsMillis;
    }

    private String accountId;
    private String clientId;
    private Long clientTsMillis;
}
