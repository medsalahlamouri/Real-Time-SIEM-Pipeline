# Guided demo

This walkthrough presents the platform end to end in about twenty minutes: deployment, detection of real attacks, viewing the results, then fault tolerance.

```
attacker (Alpine) ──SSH / HTTP──► ubuntu-srv (Filebeat) ──5044──► Logstash ──► Kafka ──► Spark ──┬──► Cassandra
                                                                                                 └──► Elasticsearch ──► Kibana
```

All CQL queries use `toDate(now())` (today's date in UTC): no date needs to be changed.

---

## 1. Preparation

```bash
cd Real-Time-SIEM-Pipeline
docker compose up -d --build
docker compose ps -a
```

All services must be `healthy` (including `ubuntu-srv`) and the 4 initialisation jobs `Exited (0)`.

Recommended pre-check: start the detection job (step 4), then:

```bash
sh tests/verify-pipeline.sh      # must end with "pipeline working end to end"
```

Check that Filebeat is connected to Logstash:

```bash
docker compose logs --tail 20 ubuntu-srv   # "Connection to backoff(async(tcp://logstash:5044)) established"
```

Tabs to open:
- http://localhost:8080 (Spark master);
- http://localhost:5601/app/dashboards#/view/security-overview (Kibana dashboard).

---

## 2. Architecture

- Logstash normalises, Kafka transports, Spark detects, Cassandra stores, Elasticsearch indexes, Kibana visualises.
- Kafka decouples ingestion from processing: it absorbs load spikes and allows data to be replayed.
- The topic has 3 partitions: Spark reads it with 3 parallel tasks.

Details: [architecture.md](architecture.md).

---

## 3. Cluster

```bash
docker compose ps -a
docker compose exec cassandra1 nodetool status security
```

**Expected**: 3 Cassandra nodes `UN` (Up / Normal) and 2 workers `ALIVE` on http://localhost:8080.

The replication factor is 3: every row exists in 3 copies, one per node.

---

## 4. Starting the detection job (terminal 1, keep it open)

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/spark/app/detection.py
```

Wait for the line `4 queries started`: 1 query that stores the events and 1 query per rule.

> Only one job can run at a time: a second start is refused (`a detection job is already running`).
> Supervised alternative: `docker compose --profile auto up -d`, then `docker compose logs -f detection`.

| Rule | Condition | Severity |
|---|---|---|
| `bruteforce_ssh` | ≥ 5 SSH failures from the same IP within 1 min | high |
| `http_error_spike` | ≥ 20 HTTP errors (4xx/5xx) on a server within 1 min | medium |
| `success_after_failures` | Successful SSH login after ≥ 3 failures, same account, within 5 min | high |

---

## 5. Attack simulation (terminal 2)

```bash
docker compose run --rm attacker              # the 3 scenarios in a row
```

Each scenario can also be run on its own: `web` (HTTP error spike), `bruteforce` (SSH brute force), `success` (3 failures then the right password for `webadmin`).

These are real SSH connections and real HTTP requests: `ubuntu-srv` writes its logs, Filebeat ships them to Logstash, and Spark detects the attack. The IP address of the attacker container, printed at the start of the scenario, appears in the alert.

After 10 to 20 seconds, terminal 1 prints `ALERT [rule] ...`. If the attack continues within the same window, the same alert reappears with a higher counter: this is an **update**, not a duplicate.

Other modes (manual attacks from the host, direct Kafka injection): [attack-simulation.md](attack-simulation.md).

---

## 6. Viewing the results

**Kibana**: http://localhost:5601/app/dashboards#/view/security-overview

The dashboard shows the number of alerts, alerts over time by rule, the top attacking IPs, the targeted accounts and the alert list. It refreshes every 10 seconds.

Saved searches are in **Discover** → **Open**:

| Search | Content |
|---|---|
| 1 - Alerts (attackers) | Rule, severity, **attacker IPs**, **targeted accounts** |
| 2 - SSH (logins) | Every failure and success: account and IP |
| 3 - Nginx (web requests) | Requests, HTTP status codes, IPs |

Useful filters: `severity : "high"`, `username : "admin"`, `rule : "bruteforce_ssh"`.

**Cassandra**:

```bash
docker compose exec cassandra1 cqlsh -e "SELECT rule, target, event_count, description FROM security.alerts_by_day WHERE day = toDate(now());"
docker compose exec cassandra1 cqlsh -e "SELECT event_time, username, source_ip FROM security.events_by_type_day WHERE event_type = 'auth_failed' AND day = toDate(now()) LIMIT 10;"
docker compose exec cassandra1 cqlsh -e "SELECT event_time, event_type, source_ip, http_status FROM security.events_by_host_day WHERE host = 'ubuntu-srv' AND day = toDate(now()) LIMIT 10;"
```

**Elasticsearch**:

```bash
curl -s "http://localhost:9200/_cat/indices/security-*?v"
```

Key points:
- Cassandra follows the "one table per query" principle: `events_by_host_day`, `events_by_type_day`, `alerts_by_day`.
- Elasticsearch provides search and feeds the visualisation.
- Writes are idempotent: a replayed micro-batch does not create duplicates.
- SSH logs provide the attacker's **IP address** and the **targeted account**, but neither the person's identity nor the name of their machine.

---

## 7. Cassandra fault tolerance

```bash
docker compose stop cassandra3
docker compose exec cassandra1 nodetool status security      # cassandra3 = DN (Down)

# QUORUM (2 nodes out of 3): the read succeeds
docker compose exec cassandra1 cqlsh -e "CONSISTENCY QUORUM; SELECT count(*) FROM security.alerts_by_day WHERE day = toDate(now());"

# ALL (3 nodes out of 3): the read fails
docker compose exec cassandra1 cqlsh -e "CONSISTENCY ALL; SELECT count(*) FROM security.alerts_by_day WHERE day = toDate(now());"

docker compose start cassandra3                               # the node resynchronises
```

With RF = 3, the cluster survives the loss of one node as long as the quorum (2 out of 3) is reached. Spark writes with `QUORUM`: detection continues during the outage.

---

## 8. Spark recovery after a stop

1. Terminal 1: `Ctrl+C`.
2. Generate new events (step 5): they accumulate in Kafka.
3. Terminal 1: restart `spark-submit`. The missed alerts appear.

Spark resumes from the last offset stored in the checkpoint, with no loss and no duplicates.

---

## 9. Parallelism

http://localhost:4040, **Structured Streaming** tab: the 3 Kafka partitions are read by tasks spread over the 2 workers.

---

## Design decisions

| Question | Answer |
|---|---|
| Why Kafka? | It decouples ingestion from processing, absorbs bursts, allows data replay and parallel reads (3 partitions). |
| Why Cassandra **and** Elasticsearch? | Cassandra provides durable, highly available storage (RF = 3, masterless architecture) with millisecond key lookups. Elasticsearch provides full-text search and feeds Kibana. |
| Why two event tables? | In Cassandra, the model is designed per query (by host, by type): this is denormalisation. |
| How are duplicates avoided? | `event_id` is a SHA-256 fingerprint computed by Logstash. Spark deduplicates before storage **and** before the rules, and writes are idempotent (same primary key, same `_id`). |
| What does the watermark do? | It tolerates 2 minutes of lateness, then closes completed windows and releases their in-memory state. |
| What happens if Spark stops? | Messages stay in Kafka (7 days) and the checkpoint keeps the offsets and the state: recovery without loss. |
| Are the windows sliding? | No, they are tumbling: failures split over two windows may not trigger an alert. Sliding windows would cover this case at the cost of more state. |
| Why is an alert printed several times? | `update` mode: the alert is updated when the counter grows. In storage, it is the same row (stable `alert_id`). |
| How is quality ensured? | 19 rule unit tests, an end-to-end test (`tests/verify-pipeline.sh`) and GitHub Actions continuous integration. |
| What are the next steps? | High availability (3-broker Kafka cluster, multi-node Elasticsearch) and automated response to alerts (notifications, IP blocking): see the roadmap in the [README](../README.md#roadmap). |

---

## Shutdown

```bash
docker compose stop        # stop, data kept
docker compose down -v     # full removal, data included
```
