package com.distributedsystems.paxos.service;

import lombok.AllArgsConstructor;
import lombok.Getter;

@Getter
@AllArgsConstructor
public class TransferOp {
    private final String from;
    private final String to;
    private final long amount;
}
