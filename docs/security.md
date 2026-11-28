# Security

The platform ships with a **demonstration** configuration, designed to run with a single command on an isolated host. Several protections are deliberately disabled to keep deployment simple and to make the simulated attacks possible. This document defines that scope and the measures to apply before any real-world exposure.

## Scope of the default configuration

| Item | Default configuration | Recommended hardening for production |
|---|---|---|
| Elasticsearch / Kibana | Security disabled (`xpack.security.enabled=false`) | Authentication, roles (RBAC), TLS on HTTP and transport |
| Kibana (5601) | No authentication, listens on `127.0.0.1` only | Access behind authentication (SSO, reverse proxy) |
| Beats → Logstash (5044) | Unencrypted, Docker network only | Mutual TLS between Filebeat and Logstash (client certificates) |
| Kafka | `PLAINTEXT`, 1 broker (RF = 1) | SASL/SCRAM + TLS, per-topic ACLs, 3 brokers, RF = 3 |
| Cassandra | No authentication, unencrypted inter-node traffic | `PasswordAuthenticator`, roles, client and inter-node encryption |
| SSH on `ubuntu-srv` | Weak password, listens on `127.0.0.1` only | SSH keys only, fail2ban, no public exposure |
| `.env` | Versioned (demonstration values, no real secret) | Secrets out of the repository: `.env` ignored, secret manager (Vault, Docker secrets) |

## Network exposure

| Port | Service | Exposure |
|---|---|---|
| 5601 | Kibana | `127.0.0.1` only |
| 9200 | Elasticsearch | `127.0.0.1` only |
| 8080 – 8082, 4040, 4041 | Spark UIs | `127.0.0.1` only |
| 2222, 8090 | SSH and Nginx of `ubuntu-srv` | `127.0.0.1` only |
| 5044 | Logstash (Beats) | Not published: Docker network `bigdata-net` only |

Kafka and Cassandra are reachable on the internal Docker network `bigdata-net` only. No service is exposed outside the Docker host.

## Good practices

- Do not expose this configuration on the Internet or on an untrusted network.
- Change `SRV_USER` and `SRV_PASSWORD` if the default values are not suitable for your environment.
- Before any production use, apply the hardening measures listed above, starting with Elasticsearch/Kibana authentication and TLS on every flow.
