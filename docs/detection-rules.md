# Detection rules

Detection is performed by the Spark Structured Streaming job [`pipeline/spark/app/detection.py`](../pipeline/spark/app/detection.py). Each rule is an independent streaming query with its own checkpoint (Kafka offsets and aggregation state).

## Rules

| Rule | Trigger condition | Window | Target | Severity |
|---|---|---|---|---|
| `bruteforce_ssh` | ≥ 5 SSH failures from **the same IP address** | 1 min | the IP address | high |
| `http_error_spike` | ≥ 20 HTTP errors (4xx/5xx) on **the same server** | 1 min | the server | medium |
| `success_after_failures` | **Successful** SSH login after ≥ 3 failures on **the same account** | 5 min | the account | high |

Thresholds and windows can be changed through environment variables (`R1_THRESHOLD`, `R1_WINDOW`, `R2_…`, `R3_MIN_FAILURES`, `R3_WINDOW`).

## How it works

- **Tumbling windows**: time is split into fixed slices (for example 22:19:00 – 22:20:00), and events are counted per slice **according to their actual time** (`timestamp`), not their arrival time.
- **2-minute watermark**: Spark accepts events arriving up to 2 minutes late, then closes completed windows and releases their in-memory state.
- **`update` mode**: the alert is emitted as soon as the threshold is reached, then **updated** when the counter grows within the same window. The Spark console then prints a new `ALERT` line with the new counter. In Cassandra and Elasticsearch, the row is **overwritten**, not duplicated, because the `alert_id` is stable (rule + host + target + window start).
- **No double counting**:
  - a non-existent account produces `Invalid user` then `Failed password` for the same attempt: the rule keeps the larger of the two counters, not their sum;
  - an event re-sent by Filebeat is removed by deduplication before the rules.

## Alert format

Each alert is written to the Cassandra table `security.alerts_by_day` and to the Elasticsearch index `security-alerts`, with the following fields:

| Field | Description |
|---|---|
| `alert_id` | Stable identifier: rule + host + target + window start |
| `alert_time` | Trigger time |
| `rule` | `bruteforce_ssh`, `http_error_spike` or `success_after_failures` |
| `host` | Server concerned |
| `target` | Element monitored by the rule: IP address, server or account |
| `event_count` | Number of events counted in the window |
| `window_start`, `window_end` | Bounds of the time window |
| `severity` | `medium` or `high` |
| `description` | Human-readable message, identical to the `ALERT` line of the console |
| `usernames`, `source_ips` | Targeted accounts and source IP addresses observed |
| `last_updated` | Last update of the alert (`update` mode) |

## Configuration

Thresholds, windows, micro-batch interval and watermark can be changed without touching the code. The list of variables is given in [Deployment and operations](deployment.md#configuration-env).

When the plan of a rule changes (new aggregation, new grouping key), the `RULES_STATE_VERSION` constant in `detection.py` is incremented: the rules restart from a new checkpoint instead of failing on the incompatible state of the previous plan.
