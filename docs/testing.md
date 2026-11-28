# Testing and resilience

## Automated tests

### Rule unit tests (19 tests)

[`tests/test_detection.py`](../tests/test_detection.py) checks the job code **without Kafka, Cassandra or Elasticsearch**:
- cleaning: unreadable dates rejected, invalid IPs, default values, category, missing identifier;
- each rule: threshold reached or not, edge cases (different IPs, success before the failures, non-existent account counted once);
- deduplication;
- a **complete Structured Streaming flow**, from input to outputs.

```bash
# Inside the Spark container (nothing to install)
docker compose exec spark-master /opt/spark/bin/spark-submit --master "local[2]" /opt/spark/tests/test_detection.py

# Or locally (Java 17 + Python 3.11)
pip install -r requirements-dev.txt
python -m unittest discover -s tests -v
```

The write functions are passed as parameters to `start_queries`: the tests replace them with functions that collect the results in memory.

### End-to-end test

[`tests/verify-pipeline.sh`](../tests/verify-pipeline.sh) checks the real pipeline once `docker compose up -d` has completed and the Spark job is running:

```bash
sh tests/verify-pipeline.sh        # Git Bash, WSL, Linux or macOS
```

```
== 1. Services
  [OK]     kafka … kibana
  [OK]     Spark detection job running
== 2. Test event injection
[test] 37 events sent to topic security-logs
== 3. Alerts in Elasticsearch (waiting up to 120 s)
  [OK]     3 alerts indexed (waited 10 s): bruteforce_ssh http_error_spike success_after_failures
== 4. Alerts in Cassandra (QUORUM read)
  [OK]     3 rules present in security.alerts_by_day
== Result: pipeline working end to end
```

Only alerts written **after the injection** count: a previous run cannot distort the result.

### Continuous integration

On every `push`, GitHub Actions ([`.github/workflows/ci.yml`](../.github/workflows/ci.yml)):
- validates `docker-compose.yml`, the shell scripts (`sh -n` and `shellcheck`), the JSON and NDJSON files, and the line endings;
- runs the unit tests.

---

## Platform resilience

### Cassandra fault tolerance (RF = 3)

```bash
docker compose stop cassandra3                                 # one node fails
docker compose exec cassandra1 nodetool status security       # cassandra3 = DN (Down)

# QUORUM (2 nodes out of 3): the read succeeds
docker compose exec cassandra1 cqlsh -e "CONSISTENCY QUORUM; SELECT count(*) FROM security.alerts_by_day WHERE day = toDate(now());"

# ALL (3 nodes out of 3): the read fails
docker compose exec cassandra1 cqlsh -e "CONSISTENCY ALL; SELECT count(*) FROM security.alerts_by_day WHERE day = toDate(now());"

docker compose start cassandra3                                # the node comes back (hinted handoff)
```

During the outage, Spark keeps writing with `QUORUM`. To see which nodes hold the replicas of a partition:

```bash
docker compose exec cassandra1 nodetool getendpoints security events_by_host_day "ubuntu-srv:2026-11-26"
```

### Spark recovery after a failure

1. Stop the job (`Ctrl+C`, or `docker compose restart spark-master`).
2. Generate events: attacks or `inject-test-events.sh`. They accumulate in Kafka.
3. Restart the job: it resumes **from the last offset stored in the checkpoint**. No message is lost, and replayed batches do not create duplicates.

In supervised mode, run `docker compose kill detection`: Docker restarts the job by itself.

### Kafka → Spark parallelism

```bash
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic security-logs
```

In the driver UI (4040), each micro-batch reads the 3 partitions with 3 tasks spread over the 2 workers, which provide 4 cores in total.
