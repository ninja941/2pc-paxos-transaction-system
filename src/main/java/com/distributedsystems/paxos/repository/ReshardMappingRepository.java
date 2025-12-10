package com.distributedsystems.paxos.repository;

import com.distributedsystems.paxos.model.ReshardMapping;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ReshardMappingRepository extends JpaRepository<ReshardMapping, Long> {
}
