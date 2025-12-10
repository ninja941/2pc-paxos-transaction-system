package com.distributedsystems.paxos.apiGateway.dto;

import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@NoArgsConstructor
public class BalanceResponse {
    private boolean success;
    private String leaderId;
    private Long balance;
    private String message;

    public static BalanceResponse ok(String leaderId, Long balance) {
        BalanceResponse r = new BalanceResponse();
        r.success = true;
        r.leaderId = leaderId;
        r.balance = balance;
        r.message = "ok";
        return r;
    }

    public static BalanceResponse fail(String leaderId, String msg) {
        BalanceResponse r = new BalanceResponse();
        r.success = false;
        r.leaderId = leaderId;
        r.message = msg;
        return r;
    }
}
