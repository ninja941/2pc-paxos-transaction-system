package com.distributedsystems.paxos.client;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.autoconfigure.orm.jpa.HibernateJpaAutoConfiguration;
import org.springframework.context.annotation.Profile;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;

@SpringBootApplication(
        scanBasePackages = {
                "com.distributedsystems.paxos.apiGateway",
                "com.distributedsystems.paxos.client",
                "com.distributedsystems.paxos.csvStimulatorService",
                "com.distributedsystems.paxos.controller",
                "com.distributedsystems.paxos.benchmark",
                "com.distributedsystems.paxos.service"
        },
        exclude = {
                DataSourceAutoConfiguration.class,
                HibernateJpaAutoConfiguration.class
        }
)

@Profile("client")
public class PaxosClientApplication {

    public static void main(String[] args) {
        System.setProperty("spring.profiles.active", System.getProperty("spring.profiles.active", "client"));
        SpringApplication.run(PaxosClientApplication.class, args);
    }
}
