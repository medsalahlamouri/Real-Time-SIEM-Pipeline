"""
=====================================================================
 Spark Structured Streaming — security event detection
=====================================================================

 Processing chain:

   Kafka (security-logs)
     └─► 1. stream ingestion
         2. JSON parsing (common schema produced by Logstash)
         3. cleaning (dates, missing fields, formats)
         4. enrichment (category)
         5. deduplication (event_id): a re-sent event is counted only once
         ├─► "events" query: events → Cassandra (2 tables) + Elasticsearch
         └─► 3 "rule" queries: alerts → Cassandra + Elasticsearch

 Detection rules (time windows on the event time):
   R1 bruteforce_ssh         : >= 5 SSH failures from the same IP within 1 min
   R2 http_error_spike       : >= 20 HTTP errors on the same server within 1 min
   R3 success_after_failures : successful SSH login after >= 3 failures,
                               same account, within 5 min

 Run (from the project directory):
   docker compose exec spark-master /opt/spark/bin/spark-submit /opt/spark/app/detection.py
 or as a supervised service:
   docker compose --profile auto up -d
"""

import json
import os
import sys
import urllib.request

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

# ---------------------------------------------------------------------
# Settings (overridable through environment variables)
# ---------------------------------------------------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "security-logs")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/opt/spark/checkpoint")
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "10 seconds")
APP_NAME = "security-logs-detection"
# Spark master UI: used to check that no other detection job is already
# using the checkpoint (empty = no check)
SPARK_MASTER_UI = os.getenv("SPARK_MASTER_UI", "")

CASSANDRA_KEYSPACE = "security"
ES_EVENTS_INDEX = "security-events"
ES_ALERTS_INDEX = "security-alerts"

# Tolerated delay for late events (clock skew, network)
WATERMARK_DELAY = os.getenv("WATERMARK_DELAY", "2 minutes")

# Rule thresholds and windows
R1_THRESHOLD, R1_WINDOW = int(os.getenv("R1_THRESHOLD", "5")), os.getenv("R1_WINDOW", "1 minute")
R2_THRESHOLD, R2_WINDOW = int(os.getenv("R2_THRESHOLD", "20")), os.getenv("R2_WINDOW", "1 minute")
R3_MIN_FAILURES, R3_WINDOW = int(os.getenv("R3_MIN_FAILURES", "3")), os.getenv("R3_WINDOW", "5 minutes")

# ---------------------------------------------------------------------
# Common schema (contract with Logstash)
# ---------------------------------------------------------------------
EVENT_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("timestamp", T.StringType()),
    T.StructField("source", T.StringType()),
    T.StructField("host", T.StringType()),
    T.StructField("service", T.StringType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("username", T.StringType()),
    T.StructField("source_ip", T.StringType()),
    T.StructField("message", T.StringType()),
    T.StructField("severity", T.StringType()),
    T.StructField("http_status", T.IntegerType()),
])

EVENT_COLUMNS = [
    "event_id", "event_time", "day", "host", "source", "service", "category",
    "event_type", "username", "source_ip", "http_status", "message",
    "severity", "kafka_partition", "kafka_offset",
]

ALERT_COLUMNS = [
    "alert_id", "alert_time", "day", "rule", "host", "target", "event_count",
    "window_start", "window_end", "severity", "description", "last_updated",
    "usernames", "source_ips",
]

IPV4_REGEX = r"^((25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)\.){3}(25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)$"
IPV6_REGEX = r"^[0-9a-fA-F:]+$"
SEVERITIES = ["info", "low", "medium", "high"]


def log(message: str) -> None:
    print(f"[detection] {message}", flush=True)


# =====================================================================
# 1. KAFKA STREAM INGESTION
# =====================================================================
def read_kafka(spark: SparkSession) -> DataFrame:
    """Raw stream: one row per Kafka message (value = JSON bytes)."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        # First start: the whole topic; afterwards: resume from the last
        # offset stored in the checkpoint
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", 10000)
        .load()
        .select(
            F.col("value").cast("string").alias("value"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
        )
    )


# =====================================================================
# 2 to 4. PARSING, CLEANING, ENRICHMENT
# =====================================================================
def parse_and_clean(raw: DataFrame) -> DataFrame:
    """Turns raw JSON into clean, typed events."""

    # --- 2. Parsing: JSON → common schema columns ---
    parsed = raw.select(
        F.from_json("value", EVENT_SCHEMA).alias("e"),
        "kafka_partition",
        "kafka_offset",
    ).select("e.*", "kafka_partition", "kafka_offset")

    def clean_text(col_name: str, default: str):
        """Lower case, trimmed, default value when empty."""
        value = F.lower(F.trim(F.col(col_name)))
        return F.when(value.isNull() | (value == "") | (value == "-"), F.lit(default)).otherwise(value)

    ip = F.trim(F.col("source_ip"))

    cleaned = (
        parsed
        # --- 3a. Dates: ISO 8601 text → timestamp; rejected if unreadable ---
        .withColumn("event_time", F.to_timestamp("timestamp"))
        .filter(F.col("event_time").isNotNull())
        .withColumn("day", F.to_date("event_time"))
        # --- 3b. Missing fields and inconsistent formats ---
        .withColumn("source", clean_text("source", "unknown"))
        .withColumn("host", clean_text("host", "unknown"))
        .withColumn("service", clean_text("service", "unknown"))
        .withColumn("event_type", clean_text("event_type", "other"))
        .withColumn("username", clean_text("username", "unknown"))
        .withColumn(
            "severity",
            F.when(F.lower(F.col("severity")).isin(SEVERITIES), F.lower(F.col("severity")))
            .otherwise(F.lit("info")),
        )
        # IP address kept only when valid
        .withColumn(
            "source_ip",
            F.when(ip.rlike(IPV4_REGEX) | (ip.contains(":") & ip.rlike(IPV6_REGEX)), ip),
        )
        .withColumn("message", F.coalesce(F.col("message"), F.lit("")))
        # Missing event_id (should not happen): fingerprint of the content
        .withColumn(
            "event_id",
            F.coalesce(
                F.col("event_id"),
                F.sha2(F.concat_ws("|", "host", "timestamp", "message", "kafka_partition", "kafka_offset"), 256),
            ),
        )
        # --- 4. Enrichment: event category ---
        .withColumn(
            "category",
            F.when(F.col("event_type").isin("auth_failed", "auth_success", "invalid_user"),
                   F.lit("authentication"))
            .when(F.col("event_type").isin("http_access", "http_error", "web_server_error"), F.lit("web"))
            .otherwise(F.lit("system")),
        )
        # Watermark: Spark accepts events up to WATERMARK_DELAY late, then
        # releases the state of completed windows
        .withWatermark("event_time", WATERMARK_DELAY)
    )
    return cleaned


def deduplicate(events: DataFrame) -> DataFrame:
    """5. Duplicates: a Beat may re-send an event after a network outage;
    it keeps the same event_id (fingerprint computed by Logstash).

    Deduplication is applied before storage AND before the rules: a
    re-sent event is neither stored twice nor counted twice in an alert.

    In streaming mode, the deduplication state is released by the
    watermark. On a static DataFrame (unit tests), dropDuplicates is enough."""
    if events.isStreaming:
        return events.dropDuplicatesWithinWatermark(["event_id"])
    return events.dropDuplicates(["event_id"])


def prepare_events(raw: DataFrame) -> DataFrame:
    """Steps 2 to 5: raw Kafka stream → clean, unique events."""
    return deduplicate(parse_and_clean(raw))


# =====================================================================
# 5. DETECTION RULES
# =====================================================================
def _to_alerts(agg: DataFrame, rule: str, target_col: str, severity: str, description) -> DataFrame:
    """Maps an aggregation to the common alert format.

    The aggregation provides the "usernames" (targeted accounts) and
    "source_ips" (addresses that produced the events) lists."""
    return (
        agg.select(
            F.lit(rule).alias("rule"),
            F.col("host"),
            F.col(target_col).cast("string").alias("target"),
            F.col("event_count").cast("int").alias("event_count"),
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.lit(severity).alias("severity"),
            description.alias("description"),
            F.col("usernames"),
            F.col("source_ips"),
        )
        .withColumn("alert_time", F.col("window_start"))
        .withColumn("day", F.to_date("window_start"))
        # Stable identifier: an updated alert keeps the same id
        .withColumn(
            "alert_id",
            F.sha2(F.concat_ws("|", "rule", "host", "target", F.col("window_start").cast("string")), 256),
        )
        .withColumn("last_updated", F.current_timestamp())
    )


def rule_bruteforce_ssh(events: DataFrame) -> DataFrame:
    """R1 — repeated SSH failures from the same IP address."""
    agg = (
        events.filter((F.col("service") == "ssh")
                      & F.col("event_type").isin("auth_failed", "invalid_user")
                      & F.col("source_ip").isNotNull())
        .groupBy(F.window("event_time", R1_WINDOW), "host", "source_ip")
        .agg(
            F.sum(F.when(F.col("event_type") == "auth_failed", 1).otherwise(0)).alias("password_failures"),
            F.sum(F.when(F.col("event_type") == "invalid_user", 1).otherwise(0)).alias("invalid_users"),
            F.collect_set("username").alias("usernames"),
        )
        # A non-existent account produces "Invalid user" and possibly
        # "Failed password": the larger of the two counters is kept so the
        # same attempt is not counted twice
        .withColumn("event_count", F.greatest("password_failures", "invalid_users"))
        .filter(F.col("event_count") >= R1_THRESHOLD)
        .withColumn("source_ips", F.array("source_ip"))
    )
    description = F.format_string(
        "%d SSH failures from %s (targeted accounts: %s)",
        F.col("event_count"), F.col("source_ip"), F.concat_ws(", ", "usernames"),
    )
    return _to_alerts(agg, "bruteforce_ssh", "source_ip", "high", description)


def rule_http_error_spike(events: DataFrame) -> DataFrame:
    """R2 — unusual rise of HTTP errors (4xx/5xx) on a server."""
    agg = (
        events.filter(F.col("event_type") == "http_error")
        .groupBy(F.window("event_time", R2_WINDOW), "host")
        .agg(
            F.count("*").alias("event_count"),
            F.approx_count_distinct("source_ip").alias("distinct_ips"),
            F.collect_set("source_ip").alias("source_ips"),
        )
        .filter(F.col("event_count") >= R2_THRESHOLD)
        .withColumn("target", F.col("host"))
        # A web access log does not target an account
        .withColumn("usernames", F.expr("cast(array() as array<string>)"))
    )
    description = F.format_string(
        "%d HTTP errors on %s from %d IP address(es)",
        F.col("event_count"), F.col("host"), F.col("distinct_ips"),
    )
    return _to_alerts(agg, "http_error_spike", "target", "medium", description)


def rule_success_after_failures(events: DataFrame) -> DataFrame:
    """R3 — successful SSH login after several failures (guessed password?)."""
    failed = F.col("event_type") == "auth_failed"
    success = F.col("event_type") == "auth_success"
    agg = (
        events.filter((F.col("service") == "ssh") & (failed | success) & (F.col("username") != "unknown"))
        .groupBy(F.window("event_time", R3_WINDOW), "host", "username")
        .agg(
            F.sum(F.when(failed, 1).otherwise(0)).alias("failures"),
            F.min(F.when(failed, F.col("event_time"))).alias("first_failure"),
            F.max(F.when(success, F.col("event_time"))).alias("last_success"),
            F.count("*").alias("event_count"),
            F.collect_set("source_ip").alias("source_ips"),
        )
        .filter(
            (F.col("failures") >= R3_MIN_FAILURES)
            & F.col("last_success").isNotNull()
            & (F.col("last_success") > F.col("first_failure"))
        )
        .withColumn("usernames", F.array("username"))
    )
    description = F.format_string(
        "Successful login of account %s on %s after %d failure(s) (IP: %s)",
        F.col("username"), F.col("host"), F.col("failures").cast("int"), F.concat_ws(", ", "source_ips"),
    )
    return _to_alerts(agg, "success_after_failures", "username", "high", description)


RULES = {
    "r1_bruteforce_ssh": rule_bruteforce_ssh,
    "r2_http_error_spike": rule_http_error_spike,
    "r3_success_after_failures": rule_success_after_failures,
}

# Version of the rule plans. A checkpoint stores the state of one specific
# plan: if the plan changes (new step, new aggregation column), Spark
# refuses to resume the old state. Incrementing this value gives the rules
# a new checkpoint; they re-read the topic from the beginning (alerts are
# rewritten identically: same alert_id).
#   v2: events deduplicated before the rules
#   v3: English field names
RULES_STATE_VERSION = "v3"


# =====================================================================
# 6. OUTPUT: Cassandra (primary storage) + Elasticsearch (index)
#
# foreachBatch provides an "at least once" guarantee. Writes are
# idempotent (same primary key in Cassandra, same _id in Elasticsearch):
# a micro-batch replayed after a failure does not create duplicates.
# =====================================================================
def _write_cassandra(df: DataFrame, table: str) -> None:
    (df.write.format("org.apache.spark.sql.cassandra")
       .mode("append")
       .options(keyspace=CASSANDRA_KEYSPACE, table=table)
       .save())


def _write_elasticsearch(df: DataFrame, index: str, id_column: str) -> None:
    (df.write.format("org.elasticsearch.spark.sql")
       .mode("append")
       .option("es.mapping.id", id_column)
       .save(index))


def _iso(col_name: str):
    """Timestamp → ISO 8601 UTC text, the format expected by the ES mapping."""
    return F.date_format(F.col(col_name), "yyyy-MM-dd'T'HH:mm:ss.SSSXXX")


def write_events(batch: DataFrame, batch_id: int) -> None:
    batch = batch.select(*EVENT_COLUMNS).persist()
    count = batch.count()
    if count:
        # Cassandra denormalisation: one table per query
        _write_cassandra(batch, "events_by_host_day")
        _write_cassandra(batch, "events_by_type_day")
        # Elasticsearch index
        es_df = batch.withColumn("timestamp", _iso("event_time")).drop("event_time", "day")
        _write_elasticsearch(es_df, ES_EVENTS_INDEX, "event_id")
        log(f"batch {batch_id}: {count} event(s) written")
    batch.unpersist()


def write_alerts(batch: DataFrame, batch_id: int) -> None:
    batch = batch.select(*ALERT_COLUMNS).persist()
    count = batch.count()
    if count:
        _write_cassandra(batch, "alerts_by_day")
        es_df = (batch.withColumn("alert_time", _iso("alert_time"))
                      .withColumn("window_start", _iso("window_start"))
                      .withColumn("window_end", _iso("window_end"))
                      .withColumn("last_updated", _iso("last_updated"))
                      .drop("day"))
        _write_elasticsearch(es_df, ES_ALERTS_INDEX, "alert_id")
        for row in batch.select("rule", "description").collect():
            log(f"ALERT [{row.rule}] {row.description}")
    batch.unpersist()


# =====================================================================
# 7. STREAMING QUERIES
# =====================================================================
def start_queries(events: DataFrame, events_sink, alerts_sink, checkpoint_dir: str, trigger: dict):
    """Starts 1 query for the events and 1 query per rule.
    Each query has its own checkpoint (Kafka offsets + state).

    events_sink and alerts_sink are (batch, batch_id) functions: the unit
    tests replace them with functions that collect results in memory."""
    queries = [
        events.writeStream
        .queryName("events")
        .outputMode("append")
        .foreachBatch(events_sink)
        .option("checkpointLocation", f"{checkpoint_dir}/events")
        .trigger(**trigger)
        .start()
    ]
    for name, rule in RULES.items():
        queries.append(
            rule(events).writeStream
            .queryName(name)
            # update: the alert is emitted as soon as the threshold is
            # reached, then updated when the counter grows within the window
            .outputMode("update")
            .foreachBatch(alerts_sink)
            .option("checkpointLocation", f"{checkpoint_dir}/{name}_{RULES_STATE_VERSION}")
            .trigger(**trigger)
            .start()
        )
    return queries


def running_detection_apps(master_ui: str) -> list:
    """Detection jobs already running on the cluster (master JSON API).

    Two jobs writing to the same checkpoint corrupt it: for example the
    interactive job (docker compose exec) and the supervised "detection"
    service. Returns [] when the master does not respond."""
    try:
        with urllib.request.urlopen(f"{master_ui.rstrip('/')}/json/", timeout=5) as response:
            state = json.load(response)
    except (OSError, ValueError) as error:
        log(f"unable to check running jobs ({error}): starting anyway")
        return []
    return [
        app.get("id", "?") for app in state.get("activeapps", [])
        if app.get("name") == APP_NAME and app.get("state") in ("RUNNING", "WAITING", "SUBMITTED")
    ]


def main() -> None:
    if SPARK_MASTER_UI:
        others = running_detection_apps(SPARK_MASTER_UI)
        if others:
            log(f"ERROR: a detection job is already running ({', '.join(others)}).")
            log("Only one job at a time: both would share the same checkpoint.")
            log("Stop the other job: Ctrl+C in its terminal, "
                "or 'docker compose stop detection', or 'docker compose restart spark-master'.")
            sys.exit(1)

    spark = SparkSession.builder.appName(APP_NAME).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    log(f"reading topic {KAFKA_TOPIC} from {KAFKA_BOOTSTRAP}")
    events = prepare_events(read_kafka(spark))

    queries = start_queries(
        events, write_events, write_alerts, CHECKPOINT_DIR, {"processingTime": TRIGGER_INTERVAL}
    )
    log(f"{len(queries)} queries started: {', '.join(q.name for q in queries)}")
    log(f"driver UI: {os.getenv('DRIVER_UI_URL', 'http://localhost:4040')} "
        "(Structured Streaming tab)")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
