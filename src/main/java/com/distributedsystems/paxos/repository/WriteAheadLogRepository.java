package com.distributedsystems.paxos.repository;

import com.distributedsystems.paxos.model.WriteAheadLog;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;

public interface WriteAheadLogRepository extends JpaRepository<WriteAheadLog, Long> {
    Optional<WriteAheadLog> findBySequence(Long sequence);
    List<WriteAheadLog> findAllByOrderByCreatedAtAsc();
    void deleteBySequence(Long sequence);
}
