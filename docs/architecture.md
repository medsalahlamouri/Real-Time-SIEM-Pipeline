# Architecture

This document describes the components of the platform, the end-to-end flow of an event, the exchange schema between layers and the data model.

## Overview

```mermaid
flowchart LR
    subgraph SIM["Simulation environment"]
        ATK["attacker<br/>Alpine (demo profile)"]
        SRV["ubuntu-srv<br/>SSH + Nginx + Filebeat"]
    end

    ATK -- "SSH / HTTP attacks" --> SRV
    SRV -- "Beats :5044" --> LS

    LS["Logstash<br/>normalisation"] -- "JSON" --> KF["Kafka<br/>topic security-logs<br/>3 partitions"]
    KF --> SP["Spark Structured Streaming<br/>master + 2 workers<br/>cleaning + 3 rules"]
    SP -- "events + alerts" --> CS[("Cassandra<br/>3 nodes, RF = 3")]
    SP -- "events + alerts" --> ES[("Elasticsearch")]
    ES --> KB["Kibana<br/>dashboard"]
```

Text version:

```
attacker (Alpine) ──SSH / HTTP──► ubuntu-srv (SSH + Nginx + Filebeat)
                                        │  port 5044 (Docker network)
                                        ▼
   Logstash ──► Kafka ──► Spark (master + 2 workers) ──┬──► Cassandra (3 nodes, RF = 3)
  normalises   transports  cleans + detects           └──► Elasticsearch ──► Kibana
```

### Containers

| Layer | Technology | Nodes | Containers | Host port |
|---|---|---|---|---|
| Log source | Ubuntu 24.04 (OpenSSH, Nginx, rsyslog, Filebeat) | 1 | `ubuntu-srv` | 2222 (SSH), 8090 (HTTP) |
| Ingestion | Logstash | 1 | `logstash` | — (Docker network only) |
| Transport | Kafka (KRaft, no ZooKeeper) | 1 broker | `kafka` | — |
| Processing | Spark Standalone | 3 | `spark-master`, `spark-worker1`, `spark-worker2` | 8080, 8081, 8082, 4040 |
| Primary storage | Cassandra | 3 (RF = 3) | `cassandra1`, `cassandra2`, `cassandra3` | — |
| Indexing | Elasticsearch | 1 | `elasticsearch` | 9200 |
| Visualisation | Kibana | 1 | `kibana` | 5601 |

Every published port listens on `127.0.0.1`: it is reachable from the Docker host only.

**Initialisation jobs** (run once, then exit with code 0):

| Container | Action |
|---|---|
| `kafka-init` | Creates the `security-logs` topic (3 partitions, 7-day retention) |
| `cassandra-init` | Creates the `security` keyspace (RF = 3), the 3 tables and their retention |
| `elasticsearch-init` | Installs the index templates (type of each field) |
| `kibana-init` | Creates the data views, 3 saved searches and the dashboard |

**Optional services** (enabled by a profile, never started by a plain `up`):

| Container | Profile | Role |
|---|---|---|
| `attacker` | `demo` | Alpine container that runs real SSH and HTTP attacks against `ubuntu-srv` |
| `detection` | `auto` | Starts the Spark job automatically and restarts it after a failure |

**Why only four Dockerfiles?** Kafka, Cassandra, Elasticsearch and Kibana are fully configured through environment variables: their official images are enough. A Dockerfile is only needed to add something to an image:
- the pipeline for Logstash;
- the connectors for Spark;
- SSH, Nginx and Filebeat for `ubuntu-srv`;
- the attack tools for `attacker`.

---

## Role of each technology

| Technology | Role in the project | Why this choice |
|---|---|---|
| **Filebeat** | Tails the log files and ships them to Logstash | Lightweight, resumes at the right position after a restart (offset registry) |
| **Logstash** | Parses raw lines (grok), converts dates, produces the **common schema** | Rich filter set, keeps log format knowledge separate from processing |
| **Kafka** | Durable message queue between ingestion and processing | Decouples both sides, absorbs bursts, allows **replaying** data; its 3 partitions allow parallel reads |
| **Spark Structured Streaming** | Cleans, deduplicates and applies the rules on time windows | Distributed processing, fault-tolerant state (checkpoint), late event handling (watermark) |
| **Cassandra** | Primary storage of events and alerts | Fast writes, no single point of failure, replication on 3 nodes, key lookups in milliseconds |
| **Elasticsearch** | Search index | Full-text search and aggregations, data source of Kibana |
| **Kibana** | Dashboard and exploration | Code-free visualisation, automatic refresh |

---

## Event flow

Example: an attacker enters a wrong SSH password.

1. **`ubuntu-srv`**: `sshd` writes to `/var/log/auth.log`:
   `2026-11-26T22:19:04.512+01:00 ubuntu-srv sshd[812]: Failed password for invalid user admin from 172.20.0.13 port 40122 ssh2`
2. **Filebeat** reads the new line and sends it to `logstash:5044` with the file path and its position (offset).
3. **Logstash**:
   - identifies an SSH log from the `auth.log` path;
   - extracts the account `admin` and the address `172.20.0.13`;
   - converts the time to UTC;
   - classifies the event as `auth_failed` with severity `medium`;
   - computes an `event_id` (SHA-256 fingerprint of host, file, offset and message);
   - publishes the JSON to Kafka.
4. **Kafka** stores the message in one of the 3 partitions of the `security-logs` topic.
5. **Spark** processes the stream in micro-batches every 10 seconds:
   - **cleaning**: unreadable dates rejected, invalid IPs removed, default values, lower case;
   - **enrichment**: category added (`authentication`, `web` or `system`);
   - **deduplication**: a given `event_id` is processed only once;
   - **storage**: the event is written to 2 Cassandra tables and to the `security-events` index;
   - **detection**: it is counted in the 1-minute window of the `bruteforce_ssh` rule. At the 5th failure from the same IP, an alert is written to Cassandra (`alerts_by_day`) and to the `security-alerts` index.
6. **Kibana** shows the alert on the dashboard, which refreshes every 10 seconds.

---

## Common event schema

This is the **contract** between Logstash (producer) and Spark (consumer). Every event published to Kafka has this shape:

```json
{
  "event_id": "5f0c…(SHA-256)",
  "timestamp": "2026-11-26T21:19:04.512Z",
  "source": "linux",
  "host": "ubuntu-srv",
  "service": "ssh",
  "event_type": "auth_failed",
  "username": "admin",
  "source_ip": "172.20.0.13",
  "message": "2026-11-26T22:19:04.512+01:00 ubuntu-srv sshd[812]: Failed password for invalid user admin …",
  "severity": "medium",
  "http_status": null
}
```

| Field | Description |
|---|---|
| `event_id` | Unique, **deterministic** identifier: a re-sent event keeps the same identifier |
| `timestamp` | Event time, ISO 8601 in UTC |
| `source`, `host` | Origin (`linux`) and machine name |
| `service` | `ssh` or `web` |
| `event_type` | See the table below |
| `username` | Targeted account (`unknown` when absent) |
| `source_ip` | Client address (the attacker) |
| `severity` | `info`, `low`, `medium` or `high` |
| `http_status` | HTTP status code (Nginx logs only) |

Event types produced by Logstash:

| Original log | `event_type` | Severity |
|---|---|---|
| `/var/log/auth.log`: `Failed password` | `auth_failed` | medium |
| `/var/log/auth.log`: `Invalid user` | `invalid_user` | low |
| `/var/log/auth.log`: `Accepted password` / `publickey` | `auth_success` | info |
| `/var/log/auth.log`: other `sshd` lines | `ssh_event` | info |
| `/var/log/nginx/access.log`: status < 400 | `http_access` | info |
| `/var/log/nginx/access.log`: status 4xx / 5xx | `http_error` | low / medium |
| `/var/log/nginx/error.log` | `web_server_error` | medium (high for `crit`, `alert` or `emerg`) |

Other logs (`sudo`, `CRON`, `syslog`…) are dropped in Logstash.

---

## Data model

### Cassandra — `security` keyspace (RF = 3)

Cassandra tables are designed **one per query**: the same events are therefore written to two tables (denormalisation).

| Table | Partition key | Clustering key | Query served | Retention |
|---|---|---|---|---|
| `events_by_host_day` | `(host, day)` | `event_time DESC, event_id` | Events of a machine for a day | 30 days |
| `events_by_type_day` | `(event_type, day)` | `event_time DESC, event_id` | Events of a type for a day | 30 days |
| `alerts_by_day` | `day` | `alert_time DESC, alert_id` | Alerts of a day | 90 days |

- Partitioning by **day** bounds the size of each partition.
- `DESC` ordering returns the most recent rows first.
- Retention (TTL) expires rows automatically.
- Writes use `QUORUM` (2 nodes out of 3): they continue when one node is down.

The full schema is in [`pipeline/cassandra/init.cql`](../pipeline/cassandra/init.cql).

### Elasticsearch

| Index | Content | Document identifier (`_id`) |
|---|---|---|
| `security-events` | Normalised events | `event_id` |
| `security-alerts` | Alerts | `alert_id` |

The templates in [`pipeline/elasticsearch/templates/`](../pipeline/elasticsearch/templates/) set the type of each field:
- `keyword` for filters;
- `ip` for addresses;
- `date` for timestamps;
- `text` for message search.

### Idempotence

Spark writes each micro-batch with `foreachBatch`, which guarantees **at least once** delivery: after a failure, a batch may be replayed. Because the same primary key (Cassandra) and the same `_id` (Elasticsearch) are reused, **a replayed batch overwrites the data instead of duplicating it**.

---

## Versions

| Component | Version |
|---|---|
| Logstash, Elasticsearch, Kibana, Filebeat | 8.15.3 |
| Kafka | 3.8.0 (KRaft) |
| Spark | 3.5.3 (Scala 2.12, Java 17, Python 3) |
| Cassandra | 4.1 |
| Monitored server `ubuntu-srv` | Ubuntu 24.04 (OpenSSH, Nginx, rsyslog) |
| Attacker `attacker` | Alpine 3.20 (OpenSSH client, sshpass, curl) |
| Spark–Kafka connector | 3.5.3 (kafka-clients 3.4.1) |
| Spark–Cassandra connector | 3.5.1 |
| Spark–Elasticsearch connector | 8.15.3 |

All versions are defined in `.env`.
