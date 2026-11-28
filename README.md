# Real-Time SIEM Pipeline

**Real-time intrusion detection on a distributed Big Data architecture**

[![CI](https://github.com/medsalahlamouri/Real-Time-SIEM-Pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/medsalahlamouri/Real-Time-SIEM-Pipeline/actions/workflows/ci.yml)
![Docker Compose](https://img.shields.io/badge/Docker%20Compose-v2-2496ED?logo=docker&logoColor=white)
![Spark](https://img.shields.io/badge/Spark-3.5.3-E25A1C?logo=apachespark&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka-3.8.0%20KRaft-231F20?logo=apachekafka&logoColor=white)
![Cassandra](https://img.shields.io/badge/Cassandra-4.1-1287B1?logo=apachecassandra&logoColor=white)
![Elastic](https://img.shields.io/badge/Elastic-8.15.3-005571?logo=elastic&logoColor=white)
![License](https://img.shields.io/badge/license-MIT-green)

Real-Time SIEM Pipeline is a SIEM-style platform that **collects SSH and Nginx logs from a Linux server, normalises them, detects attacks in real time** (SSH brute force, HTTP error spike, successful login after failures) and **stores, indexes and visualises** events and alerts.

The whole pipeline (15 containers) is deployed with a single Docker Compose command. A built-in simulation environment launches real attacks: alerts show up within 10 to 20 seconds in the Spark console, in Cassandra and on the Kibana dashboard.

---

## Features

- **Real-time ingestion**: Filebeat → Logstash, raw logs normalised into a single event schema.
- **Decoupled transport**: partitioned Kafka topic (3 partitions, 7-day retention), replayable.
- **Streaming detection**: Spark Structured Streaming, event-time windows, watermark, fault-tolerant state.
- **3 detection rules**, configurable through environment variables.
- **No duplicates in the output**: at-least-once delivery, deduplication on a deterministic `event_id` and idempotent writes.
- **Distributed storage**: 3-node Cassandra cluster (RF = 3, `QUORUM` writes), query-driven data model, TTL.
- **Search and visualisation**: Elasticsearch + automatically provisioned Kibana dashboard.
- **Quality**: 19 PySpark unit tests, end-to-end test, GitHub Actions continuous integration.

---

## Architecture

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

| Layer | Technology | Role |
|---|---|---|
| Collection | Filebeat 8.15 | Tails the log files, resumes from the stored offset after a restart |
| Ingestion | Logstash 8.15 | Parsing (grok), UTC date conversion, common schema, SHA-256 `event_id` |
| Transport | Kafka 3.8 (KRaft) | Durable queue between ingestion and processing, parallelism through partitions |
| Processing | Spark 3.5 Structured Streaming | Cleaning, enrichment, deduplication, rules on time windows |
| Storage | Cassandra 4.1 (3 nodes) | Highly available primary storage for events and alerts |
| Indexing | Elasticsearch 8.15 | Full-text search and aggregations |
| Visualisation | Kibana 8.15 | Dashboard and alert exploration |

Detailed description: **[docs/architecture.md](docs/architecture.md)**.

---

## Detection rules

| Rule | Condition | Window | Severity |
|---|---|---|---|
| `bruteforce_ssh` | ≥ 5 SSH failures from the same IP address | 1 min | high |
| `http_error_spike` | ≥ 20 HTTP errors (4xx/5xx) on the same server | 1 min | medium |
| `success_after_failures` | Successful SSH login after ≥ 3 failures on the same account | 5 min | high |

How they work (windows, watermark, `update` mode, no double counting): **[docs/detection-rules.md](docs/detection-rules.md)**.

---

## Quick start

**Prerequisites**: Docker Engine or Docker Desktop with Compose v2, 16 GB of RAM (12 GB allocated to Docker), 15 GB of disk space.

```bash
git clone https://github.com/medsalahlamouri/Real-Time-SIEM-Pipeline.git
cd Real-Time-SIEM-Pipeline

# 1. Build and start the platform (10 to 15 min on the first run)
docker compose up -d --build
docker compose ps -a          # services "healthy", 4 init jobs "Exited (0)"

# 2. Start the detection job (dedicated terminal: alerts are printed there)
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/spark/app/detection.py

# 3. In another terminal: simulate attacks
docker compose run --rm attacker
```

Output in the Spark console:

```
[detection] ALERT [http_error_spike] 25 HTTP errors on ubuntu-srv from 1 IP address(es)
[detection] ALERT [bruteforce_ssh] 9 SSH failures from 172.20.0.13 (targeted accounts: admin, webadmin)
[detection] ALERT [success_after_failures] Successful login of account webadmin on ubuntu-srv after 3 failure(s) (IP: 172.20.0.13)
```

Kibana dashboard: **http://localhost:5601/app/dashboards#/view/security-overview**

The detection job can also run as a supervised service (`docker compose --profile auto up -d`). All options are described in **[docs/deployment.md](docs/deployment.md)**.

---

## Repository structure

```
Real-Time-SIEM-Pipeline/
├── docker-compose.yml        # orchestration: 11 services, 4 init jobs, 2 optional services
├── .env                      # versions, ports and memory budget in one place
│
├── pipeline/                 # processing pipeline
│   ├── logstash/             # normalisation pipeline (beats → kafka)
│   ├── kafka/                # topic creation
│   ├── spark/                # Spark image + connectors, detection job (app/detection.py)
│   ├── cassandra/            # keyspace, tables, TTL
│   ├── elasticsearch/        # index templates
│   └── kibana/               # data views, saved searches, dashboard
│
├── simulation/               # simulation environment
│   ├── ubuntu-srv/           # monitored Linux server (SSH, Nginx, rsyslog, Filebeat)
│   └── attacker/             # SSH and HTTP attack scenarios (Alpine)
│
├── tests/                    # PySpark unit tests and end-to-end test
├── docs/                     # technical documentation
└── .github/workflows/ci.yml  # continuous integration
```

---

## Documentation

| Document | Content |
|---|---|
| [Architecture](docs/architecture.md) | Components, event flow, common schema, data model |
| [Detection rules](docs/detection-rules.md) | Rules, time windows, watermark, idempotence |
| [Deployment and operations](docs/deployment.md) | Prerequisites, start-up, configuration, monitoring, troubleshooting |
| [Attack simulation](docs/attack-simulation.md) | Built-in scenarios, manual attacks, direct Kafka injection |
| [Testing and resilience](docs/testing.md) | Unit tests, end-to-end test, CI, fault tolerance |
| [Security](docs/security.md) | Security scope of the environment and production hardening |
| [Guided demo](docs/demo.md) | Step-by-step demonstration and design decisions |

---

## Roadmap

### 1. High availability

| Component | Current | Next step |
|---|---|---|
| Kafka | 1 broker | 3-broker cluster, replication factor 3, `min.insync.replicas = 2`: the pipeline keeps running and loses no message if a broker goes down |
| Elasticsearch | 1 node | Multi-node cluster with index replicas and an ILM policy (daily index rotation, automatic deletion of old indices) |

### 2. Detection and automated response (SOAR)

Evolve the platform from detection to **detection and automated response**:

- **Notifications**: send `high` alerts to the security team (e-mail, Slack).
- **Automated blocking**: block the attacking IP address on the monitored server (fail2ban / firewall rule).
- **New detection rules**: port scans, URL enumeration, IP blocklists, geolocation of logins.
- **Sliding windows**: detect attacks that span two time windows.

---

## Authors

- **Mohamed Salah Lamouri** — [LinkedIn](https://www.linkedin.com/in/mohamedsalahlamouri)
- **Rayen Selmen** — [LinkedIn](https://www.linkedin.com/in/rayenselmen) · [GitHub](https://github.com/rimselmen123)

## License

Released under the [MIT](LICENSE) license.
