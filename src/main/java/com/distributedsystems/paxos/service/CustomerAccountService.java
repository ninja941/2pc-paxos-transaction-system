package com.distributedsystems.paxos.service;

import com.distributedsystems.paxos.repository.CustomerAccountRepository;
import jakarta.transaction.Transactional;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

@Service
@Profile("!client")
public class CustomerAccountService {

    private final CustomerAccountRepository accountRepository;

    public CustomerAccountService(CustomerAccountRepository accountRepository) {
        this.accountRepository = accountRepository;
    }

    /**
     * Reset all account balances to the provided value without deleting rows.
     * Used only by benchmark flow to ensure a clean starting state.
     */
    @Transactional
    public void resetAllAccountsForBenchmark(int balance) {
        accountRepository.resetAllBalances(balance);
    }
}
