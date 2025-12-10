package com.distributedsystems.paxos.repository;
import com.distributedsystems.paxos.model.CustomerAccount;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.Optional;

public interface CustomerAccountRepository extends JpaRepository<CustomerAccount, Long> {
    Optional<CustomerAccount> findByName(String name);

    @Modifying
    @Query("UPDATE CustomerAccount c SET c.balance = :bal")
    void resetAllBalances(@Param("bal") int bal);
}
