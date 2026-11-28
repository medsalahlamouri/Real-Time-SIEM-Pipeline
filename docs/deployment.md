# Deployment and operations

This guide covers installation, starting the detection job, viewing the results, configuration and troubleshooting.

## Prerequisites

| Item | Value |
|---|---|
| Operating system | Windows 10/11 with Docker Desktop (WSL2), or Linux / macOS with Docker Engine |
| Docker Compose | v2 (`docker compose`, without a hyphen) |
| RAM | 16 GB minimum (the sum of container limits is about 11.25 GB) |
| Disk | 15 GB free |
| Internet | First start only (Docker images and Spark connectors) |

### Memory allocated to WSL2 (Windows)

Create or edit `C:\Users\<name>\.wslconfig`:

```ini
[wsl2]
memory=12GB
processors=4
```

Then run `wsl --shutdown` in PowerShell and restart Docker Desktop.

---

## Start-up

```bash
git clone https://github.com/medsalahlamouri/Real-Time-SIEM-Pipeline.git
cd Real-Time-SIEM-Pipeline

# 1. Build and start (10 to 15 min on the first run, 2 to 3 min afterwards)
docker compose up -d --build

# 2. Wait until all services are "healthy"
#    and the 4 init jobs are "Exited (0)"
docker compose ps -a

# 3. Start the detection job (dedicated terminal: alerts are printed there)
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/spark/app/detection.py

# 4. In another terminal: launch the attacks
docker compose run --rm attacker
```

Then open the dashboard: **http://localhost:5601/app/dashboards#/view/security-overview**

Start-up order, handled automatically by `depends_on` and the healthchecks:

1. `kafka`, `cassandra1`, `elasticsearch`, `spark-master`
2. `kafka-init`; `cassandra2` then `cassandra3` (one node at a time: two nodes must not join the ring simultaneously); `elasticsearch-init`; Spark workers
3. `logstash` (after the topic is created), `cassandra-init`, `kibana`
4. `ubuntu-srv` (after Logstash), `kibana-init`

All commands use the **service name** (`docker compose exec cassandra1 …`), never the container name.

---

## Running the detection job: interactive or supervised

| | Interactive mode | Supervised mode (service) |
|---|---|---|
| Start | `docker compose exec spark-master /opt/spark/bin/spark-submit /opt/spark/app/detection.py` | `docker compose --profile auto up -d` |
| Alerts | Printed in the terminal | `docker compose logs -f detection` |
| Driver UI | http://localhost:4040 | http://localhost:4041 |
| After a failure | Restart manually | Restarted automatically by Docker |
| Stop | `Ctrl+C` | `docker compose stop detection` |

Both modes write to **the same checkpoint**: run **only one at a time**. `detection.py` checks with the Spark master that no other detection job is running and refuses to start otherwise.

At start-up, the job prints:

```
[detection] reading topic security-logs from kafka:9092
[detection] 4 queries started: events, r1_bruteforce_ssh, r2_http_error_spike, r3_success_after_failures
[detection] driver UI: http://localhost:4040 (Structured Streaming tab)
```

The 4 queries are 1 query that stores the events and 1 query per rule. Each has its own checkpoint, holding its Kafka offsets and its state.

---

## Viewing the results

### Kibana — http://localhost:5601

| Page | Link | Content |
|---|---|---|
| **Dashboard** | [/app/dashboards#/view/security-overview](http://localhost:5601/app/dashboards#/view/security-overview) | Alert and event counts, alerts over time by rule, activity by service, top attacking IPs, targeted accounts, events by type, alert list |
| 1 - Alerts (attackers) | [/app/discover#/view/alerts-overview](http://localhost:5601/app/discover#/view/alerts-overview) | Rule, severity, attacker IPs, targeted accounts |
| 2 - SSH (logins) | [/app/discover#/view/ssh-logins](http://localhost:5601/app/discover#/view/ssh-logins) | Every failure and success: account and IP |
| 3 - Nginx (web requests) | [/app/discover#/view/nginx-requests](http://localhost:5601/app/discover#/view/nginx-requests) | Requests, HTTP status codes, IPs |

All pages show the last 24 hours and refresh every 10 seconds. Example KQL filters: `severity : "high"`, `username : "admin"`, `source_ip : "172.20.0.13"`.

SSH logs provide the attacker's **IP address** and the **targeted account**, but neither the person's identity nor the name of their machine.

### Cassandra (CQL)

`toDate(now())` is today's date (UTC): no date needs to be typed.

```bash
# Cluster status: 3 nodes "UN" (Up / Normal)
docker compose exec cassandra1 nodetool status security

# Today's alerts
docker compose exec cassandra1 cqlsh -e "SELECT alert_time, rule, target, event_count, description FROM security.alerts_by_day WHERE day = toDate(now());"

# Today's authentication failures
docker compose exec cassandra1 cqlsh -e "SELECT event_time, username, source_ip FROM security.events_by_type_day WHERE event_type = 'auth_failed' AND day = toDate(now()) LIMIT 10;"

# Events of the ubuntu-srv server
docker compose exec cassandra1 cqlsh -e "SELECT event_time, event_type, source_ip, http_status FROM security.events_by_host_day WHERE host = 'ubuntu-srv' AND day = toDate(now()) LIMIT 10;"
```

### Elasticsearch

```bash
curl -s "http://localhost:9200/_cat/indices/security-*?v"
curl -s "http://localhost:9200/security-alerts/_search?pretty&size=5&sort=last_updated:desc"
```

### Layer-by-layer check

| Layer | Command | Expected result |
|---|---|---|
| Filebeat | `docker compose logs --tail 20 ubuntu-srv` | `Connection to backoff(async(tcp://logstash:5044)) established` |
| Logstash | `docker compose exec logstash curl -s "localhost:9600/_node/stats/pipelines?pretty"` | Growing `in` / `out` counters |
| Kafka | `docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic security-logs` | 3 partitions |
| Kafka | `docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic security-logs --from-beginning --max-messages 5` | 5 JSON messages |
| Spark | http://localhost:8080 | 2 workers `ALIVE`, application `security-logs-detection` running |
| Spark | http://localhost:4040 → *Structured Streaming* | 4 active queries, throughput, micro-batch duration |
| Cassandra | `docker compose exec cassandra1 nodetool status security` | 3 nodes `UN` |

---

## Configuration (.env)

All settings are centralised in [`.env`](../.env):

| Variable | Default | Role |
|---|---|---|
| `ELASTIC_VERSION`, `KAFKA_VERSION`, `SPARK_VERSION`… | see [Versions](architecture.md#versions) | Image and connector versions |
| `KAFKA_TOPIC`, `KAFKA_PARTITIONS` | `security-logs`, `3` | Topic and parallelism |
| `TZ_SOURCES` | `Africa/Tunis` | Time zone of the monitored server, for log dates without a time zone |
| `SRV_USER`, `SRV_PASSWORD` | `webadmin` / `webadmin` | Demonstration account of `ubuntu-srv` |
| `*_HEAP`, `*_MEM_LIMIT` | see the file | Java heap and memory limit of each container |

Memory budget (limits): `.env` details the calculation, **≈ 11.25 GB in total**. A limit is not actual usage: real consumption is shown by `docker stats`.

Spark job variables, passed with `-e` to `docker compose exec`:

| Variable | Default | Role |
|---|---|---|
| `TRIGGER_INTERVAL` | `10 seconds` | Micro-batch interval |
| `WATERMARK_DELAY` | `2 minutes` | Tolerated lateness |
| `R1_THRESHOLD` / `R1_WINDOW` | `5` / `1 minute` | `bruteforce_ssh` rule |
| `R2_THRESHOLD` / `R2_WINDOW` | `20` / `1 minute` | `http_error_spike` rule |
| `R3_MIN_FAILURES` / `R3_WINDOW` | `3` / `5 minutes` | `success_after_failures` rule |

---

## Stop, update and reset

```bash
docker compose stop                 # stop (data kept)
docker compose start                # restart
docker compose down                 # remove the containers (volumes kept)
docker compose down -v              # full removal, data included
```

After `down -v`, the Spark checkpoint is removed as well: the job re-reads the whole Kafka topic on the next start.

**Updating the project** (after a `git pull`):

```bash
docker compose down                 # recreates the containers and the network (data kept)
docker compose up -d --build
```

When the plan of a Spark rule changes, the `RULES_STATE_VERSION` constant in `detection.py` is incremented. The rules then restart from a new checkpoint instead of failing on the incompatible state of the previous plan.

---

## Troubleshooting

| Symptom | Probable cause | Solution |
|---|---|---|
| `cassandra2` or `cassandra3` keeps restarting | Not enough RAM | Check `.wslconfig`, close other applications |
| Elasticsearch goes to `Exited (137)` | Not enough memory | Increase `ES_MEM_LIMIT` |
| `network … not found` at start-up | Containers created by an older version | `docker compose down` then `docker compose up -d` |
| `exec: "C:/Program Files/Git/opt/spark/..."` | Git Bash converts Linux paths | Use PowerShell, or prefix: `MSYS_NO_PATHCONV=1 docker compose exec ...` |
| `ERROR: a detection job is already running` | Another job is running (interactive or `detection`) | `Ctrl+C` in its terminal, `docker compose stop detection`, or `docker compose restart spark-master` |
| `ubuntu-srv` sends nothing | Logstash not ready yet | Filebeat retries by itself; otherwise `docker compose restart ubuntu-srv` |
| No alert | Spark job not started, threshold split over two windows, clock skew | Start the job; re-run the attack; check the host clock |
| Kibana is empty | Time range too short | Select **Last 24 hours** |
| Spark `build` error | Maven Central unreachable | Check Internet access, re-run `docker compose build spark-master` |
| Change of `spark.sql.shuffle.partitions` rejected | Existing checkpoint | `docker compose down` then `docker volume rm siem-pipeline_spark-checkpoint` |
