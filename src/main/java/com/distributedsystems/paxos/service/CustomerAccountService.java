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

    @Transactional
    public void resetAllAccountsForBenchmark(int balance) {
        accountRepository.resetAllBalances(balance);
    }
}
