"""
=====================================================================
 Unit tests of the Spark job (pipeline/spark/app/detection.py)
=====================================================================

 They check, without Kafka, Cassandra or Elasticsearch:
   - event cleaning (dates, IP addresses, default values, category)
   - the 3 detection rules (thresholds, edge cases)
   - deduplication (a re-sent event is counted only once)
   - the complete streaming plan (input → rules → outputs)

 Run inside the Spark container (nothing to install):
   docker compose exec spark-master /opt/spark/bin/spark-submit \
       --master "local[2]" /opt/spark/tests/test_detection.py

 Run locally (Java 17 + pip install pyspark==3.5.3):
   python -m unittest discover -s tests -v
=====================================================================
"""

import json
import os
import shutil
import sys
import tempfile
import unittest
import warnings
from datetime import datetime, timedelta, timezone

# detection.py: ../pipeline/spark/app (repository) or /opt/spark/app (container)
HERE = os.path.dirname(os.path.abspath(__file__))
for candidate in (os.path.join(HERE, "..", "pipeline", "spark", "app"), "/opt/spark/app"):
    if os.path.isfile(os.path.join(candidate, "detection.py")):
        sys.path.insert(0, os.path.abspath(candidate))
        break

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

import detection  # noqa: E402

# Reference instant aligned on the start of a 5-minute window: all the
# events of a test fall into the same windows
BASE = datetime(2026, 11, 26, 10, 0, 0, tzinfo=timezone.utc)


def ts(seconds: int) -> str:
    return (BASE + timedelta(seconds=seconds)).strftime("%Y-%m-%dT%H:%M:%S.000Z")


def event(n, seconds, event_type, service="ssh", username="root",
          source_ip="10.0.0.5", host="web01", http_status=None, severity="medium",
          event_id=None, timestamp=None):
    """An event in the common schema produced by Logstash."""
    return {
        "event_id": event_id or f"evt-{n}",
        "timestamp": timestamp if timestamp is not None else ts(seconds),
        "source": "linux",
        "host": host,
        "service": service,
        "event_type": event_type,
        "username": username,
        "source_ip": source_ip,
        "message": f"message {n}",
        "severity": severity,
        "http_status": http_status,
    }


class DetectionTestCase(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        # PySpark internal sockets (py4j): harmless warnings
        warnings.simplefilter("ignore", ResourceWarning)
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("detection-tests")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    def raw(self, events):
        """Static DataFrame in the format read from Kafka (value, partition, offset)."""
        rows = [(json.dumps(e), 0, i) for i, e in enumerate(events)]
        return self.spark.createDataFrame(rows, "value string, kafka_partition int, kafka_offset long")

    def prepared(self, events):
        return detection.prepare_events(self.raw(events))

    def alerts(self, rule, events):
        return rule(self.prepared(events)).collect()


# ---------------------------------------------------------------------
class TestCleaning(DetectionTestCase):

    def test_unreadable_date_rejected(self):
        rows = self.prepared([
            event(1, 0, "auth_failed"),
            event(2, 0, "auth_failed", timestamp="not a date"),
        ]).collect()
        self.assertEqual([r.event_id for r in rows], ["evt-1"])

    def test_invalid_ip_removed(self):
        rows = {r.event_id: r for r in self.prepared([
            event(1, 0, "auth_failed", source_ip="192.168.1.40"),
            event(2, 0, "auth_failed", source_ip="999.1.1.1"),
            event(3, 0, "auth_failed", source_ip="not-an-ip"),
            event(4, 0, "auth_failed", source_ip="2001:db8::1"),
        ]).collect()}
        self.assertEqual(rows["evt-1"].source_ip, "192.168.1.40")
        self.assertIsNone(rows["evt-2"].source_ip)
        self.assertIsNone(rows["evt-3"].source_ip)
        self.assertEqual(rows["evt-4"].source_ip, "2001:db8::1")

    def test_default_values_and_formats(self):
        e = event(1, 0, " AUTH_FAILED ", host="WEB01", username="-", severity="CRITICAL")
        e["service"] = None
        row = self.prepared([e]).collect()[0]
        self.assertEqual(row.event_type, "auth_failed")
        self.assertEqual(row.host, "web01")
        self.assertEqual(row.username, "unknown")
        self.assertEqual(row.service, "unknown")
        self.assertEqual(row.severity, "info")

    def test_category(self):
        rows = {r.event_id: r.category for r in self.prepared([
            event(1, 0, "auth_success"),
            event(2, 0, "http_error", service="web", http_status=404),
            event(3, 0, "ssh_event"),
        ]).collect()}
        self.assertEqual(rows, {"evt-1": "authentication", "evt-2": "web", "evt-3": "system"})

    def test_missing_event_id_computed(self):
        e = event(1, 0, "auth_failed")
        del e["event_id"]
        row = self.prepared([e]).collect()[0]
        self.assertEqual(len(row.event_id), 64)  # SHA-256 fingerprint

    def test_duplicates_removed(self):
        rows = self.prepared([
            event(1, 0, "auth_failed", event_id="same-id"),
            event(2, 1, "auth_failed", event_id="same-id"),
        ]).collect()
        self.assertEqual(len(rows), 1)


# ---------------------------------------------------------------------
class TestBruteforceRule(DetectionTestCase):

    def test_threshold_reached(self):
        alerts = self.alerts(detection.rule_bruteforce_ssh,
                             [event(i, i, "auth_failed") for i in range(5)])
        self.assertEqual(len(alerts), 1)
        self.assertEqual(alerts[0].rule, "bruteforce_ssh")
        self.assertEqual(alerts[0].target, "10.0.0.5")
        self.assertEqual(alerts[0].event_count, 5)
        self.assertEqual(alerts[0].severity, "high")
        self.assertEqual(alerts[0].source_ips, ["10.0.0.5"])

    def test_threshold_not_reached(self):
        alerts = self.alerts(detection.rule_bruteforce_ssh,
                             [event(i, i, "auth_failed") for i in range(4)])
        self.assertEqual(alerts, [])

    def test_different_ips_not_combined(self):
        events = [event(i, i, "auth_failed", source_ip=f"10.0.0.{i}") for i in range(6)]
        self.assertEqual(self.alerts(detection.rule_bruteforce_ssh, events), [])

    def test_invalid_account_counted_once(self):
        # "Invalid user" + "Failed password" = a single attempt
        events = []
        for i in range(4):
            events.append(event(2 * i, i, "invalid_user", username="admin"))
            events.append(event(2 * i + 1, i, "auth_failed", username="admin"))
        self.assertEqual(self.alerts(detection.rule_bruteforce_ssh, events), [])

    def test_resent_event_counted_once(self):
        # 4 distinct failures + 1 re-sent copy of the same event: no alert
        events = [event(i, i, "auth_failed") for i in range(4)]
        events.append(event(99, 3, "auth_failed", event_id="evt-3"))
        self.assertEqual(self.alerts(detection.rule_bruteforce_ssh, events), [])

    def test_stable_alert_id(self):
        events = [event(i, i, "auth_failed") for i in range(6)]
        first = self.alerts(detection.rule_bruteforce_ssh, events)[0].alert_id
        second = self.alerts(detection.rule_bruteforce_ssh, events)[0].alert_id
        self.assertEqual(first, second)


# ---------------------------------------------------------------------
class TestHttpErrorRule(DetectionTestCase):

    def http_errors(self, count):
        return [event(i, i % 50, "http_error", service="web", username="-",
                      source_ip=f"10.0.1.{i % 3}", http_status=404, severity="low")
                for i in range(count)]

    def test_threshold_reached(self):
        alerts = self.alerts(detection.rule_http_error_spike, self.http_errors(20))
        self.assertEqual(len(alerts), 1)
        self.assertEqual(alerts[0].target, "web01")
        self.assertEqual(alerts[0].event_count, 20)
        self.assertEqual(sorted(alerts[0].source_ips), ["10.0.1.0", "10.0.1.1", "10.0.1.2"])
        self.assertEqual(alerts[0].usernames, [])

    def test_threshold_not_reached(self):
        self.assertEqual(self.alerts(detection.rule_http_error_spike, self.http_errors(19)), [])


# ---------------------------------------------------------------------
class TestSuccessAfterFailuresRule(DetectionTestCase):

    def test_success_after_three_failures(self):
        events = [event(i, i, "auth_failed", username="webadmin") for i in range(3)]
        events.append(event(10, 10, "auth_success", username="webadmin", severity="info"))
        alerts = self.alerts(detection.rule_success_after_failures, events)
        self.assertEqual(len(alerts), 1)
        self.assertEqual(alerts[0].rule, "success_after_failures")
        self.assertEqual(alerts[0].target, "webadmin")
        self.assertEqual(alerts[0].usernames, ["webadmin"])

    def test_success_before_failures(self):
        events = [event(0, 0, "auth_success", username="webadmin", severity="info")]
        events += [event(i, i, "auth_failed", username="webadmin") for i in range(1, 4)]
        self.assertEqual(self.alerts(detection.rule_success_after_failures, events), [])

    def test_not_enough_failures(self):
        events = [event(i, i, "auth_failed", username="webadmin") for i in range(2)]
        events.append(event(10, 10, "auth_success", username="webadmin", severity="info"))
        self.assertEqual(self.alerts(detection.rule_success_after_failures, events), [])


# ---------------------------------------------------------------------
class TestStreamingPlan(DetectionTestCase):
    """Complete streaming plan: checks that Spark accepts the
    deduplication + aggregations chain and that the sinks receive the
    expected batches."""

    def setUp(self):
        self.workdir = tempfile.mkdtemp(prefix="detection-tests-")

    def tearDown(self):
        shutil.rmtree(self.workdir, ignore_errors=True)

    def test_complete_chain(self):
        source = os.path.join(self.workdir, "source")
        os.makedirs(source)
        events = [event(i, i, "auth_failed", username="webadmin") for i in range(5)]
        events.append(event(10, 10, "auth_success", username="webadmin", severity="info"))
        events += [event(100 + i, i, "http_error", service="web", http_status=404) for i in range(20)]
        events.append(event(200, 1, "auth_failed", username="webadmin", event_id="evt-1"))  # re-sent
        with open(os.path.join(source, "batch.json"), "w", encoding="utf-8") as f:
            f.write("\n".join(json.dumps(e) for e in events) + "\n")

        raw = (self.spark.readStream.text(source)
               .select(F.col("value"),
                       F.lit(0).alias("kafka_partition"),
                       F.lit(0).cast("long").alias("kafka_offset")))

        stored, alerts = [], []
        queries = detection.start_queries(
            detection.prepare_events(raw),
            lambda batch, _id: stored.extend(batch.select("event_id").collect()),
            lambda batch, _id: alerts.extend(batch.select(*detection.ALERT_COLUMNS).collect()),
            os.path.join(self.workdir, "checkpoint"),
            {"availableNow": True},
        )
        for query in queries:
            query.awaitTermination(120)
            self.assertIsNone(query.exception())

        self.assertEqual(len(stored), 26)  # 27 lines including 1 duplicate
        self.assertEqual(
            sorted(a.rule for a in alerts),
            ["bruteforce_ssh", "http_error_spike", "success_after_failures"],
        )
        bruteforce = next(a for a in alerts if a.rule == "bruteforce_ssh")
        self.assertEqual(bruteforce.event_count, 5)


# ---------------------------------------------------------------------
class TestSafeguard(unittest.TestCase):

    def test_unreachable_master(self):
        # The master does not respond: the job starts anyway
        self.assertEqual(detection.running_detection_apps("http://127.0.0.1:9"), [])


if __name__ == "__main__":
    # Run through spark-submit: unittest.main reads sys.argv
    unittest.main(argv=[sys.argv[0], "-v"])
