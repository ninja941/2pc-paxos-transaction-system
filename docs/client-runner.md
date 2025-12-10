# Paxos Client Runner

Run the replicas exactly as before (multiple terminals, each with its own `SERVER_PORT`/`GRPC_PORT`/`paxos.self`).

Then start the standalone client driver (no NodeState/DB) on profile `client`:

```bash
mvn -q -DskipTests clean package

java -Dspring.profiles.active=client \
  -cp target/classes:target/dependency/* \
  com.distributedsystems.paxos.client.PaxosClientApplication \
  classpath:csv/project3TestCases.csv 10
```

- The client uses `paxos.nodes` from `application.yaml` (client profile) to reach nodes.
- `CSVScenarioClientRunner` drives the CSV scenario without running Paxos locally, so killing n1 will not kill the driver. Only the remaining nodes participate in quorum.
