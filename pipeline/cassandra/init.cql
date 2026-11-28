-- =====================================================================
--  Cassandra — project data model (executed by cassandra-init)
--
--  Cassandra principle: one table per query to serve.
--  The same events are therefore written to two tables
--  (denormalisation), each organised for one specific lookup.
--
--  Retention (TTL, in seconds): rows expire automatically
--    events: 30 days (2,592,000 s) — alerts: 90 days (7,776,000 s)
-- =====================================================================

-- Keyspace: 3 copies of every row (one per cluster node)
CREATE KEYSPACE IF NOT EXISTS security
  WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 3}
  AND durable_writes = true;

USE security;

-- ---------------------------------------------------------------------
-- Query served: "events of a host for a given day"
--   SELECT * FROM events_by_host_day WHERE host = 'ubuntu-srv' AND day = '2026-11-26';
--   ... AND event_time >= '2026-11-26 13:00:00+0000' (time range filter)
--
-- Partition key (host, day): one partition per machine and per day
--   → bounded size, single-partition reads.
-- Clustering key (event_time DESC, event_id): newest first; event_id
--   keeps two events of the same millisecond unique.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS events_by_host_day (
    host            text,
    day             date,
    event_time      timestamp,
    event_id        text,
    source          text,
    service         text,
    category        text,
    event_type      text,
    username        text,
    source_ip       text,
    http_status     int,
    message         text,
    severity        text,
    kafka_partition int,
    kafka_offset    bigint,
    PRIMARY KEY ((host, day), event_time, event_id)
) WITH CLUSTERING ORDER BY (event_time DESC, event_id ASC)
  AND comment = 'Normalised events, looked up by host and time range';

-- ---------------------------------------------------------------------
-- Query served: "events of a given type for a given day"
--   SELECT * FROM events_by_type_day WHERE event_type = 'auth_failed' AND day = '2026-11-26';
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS events_by_type_day (
    event_type      text,
    day             date,
    event_time      timestamp,
    event_id        text,
    host            text,
    source          text,
    service         text,
    category        text,
    username        text,
    source_ip       text,
    http_status     int,
    message         text,
    severity        text,
    kafka_partition int,
    kafka_offset    bigint,
    PRIMARY KEY ((event_type, day), event_time, event_id)
) WITH CLUSTERING ORDER BY (event_time DESC, event_id ASC)
  AND comment = 'Normalised events, looked up by type and time range';

-- ---------------------------------------------------------------------
-- Query served: "alerts of a given day"
--   SELECT * FROM alerts_by_day WHERE day = '2026-11-26';
--
-- alert_id is deterministic (rule + target + window): when Spark updates
-- an alert (the counter grows), the row is replaced instead of being
-- duplicated.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS alerts_by_day (
    day             date,
    alert_time      timestamp,
    alert_id        text,
    rule            text,
    host            text,
    target          text,
    event_count     int,
    window_start    timestamp,
    window_end      timestamp,
    severity        text,
    description     text,
    last_updated    timestamp,
    usernames       list<text>,
    source_ips      list<text>,
    PRIMARY KEY ((day), alert_time, alert_id)
) WITH CLUSTERING ORDER BY (alert_time DESC, alert_id ASC)
  AND comment = 'Alerts produced by the Spark detection rules';

-- ---------------------------------------------------------------------
-- Retention (TTL). Applied with ALTER TABLE rather than in CREATE TABLE:
-- the statement also applies to tables created by a previous run
-- (CREATE ... IF NOT EXISTS does not modify them).
-- ---------------------------------------------------------------------
ALTER TABLE events_by_host_day WITH default_time_to_live = 2592000;   -- 30 days
ALTER TABLE events_by_type_day WITH default_time_to_live = 2592000;   -- 30 days
ALTER TABLE alerts_by_day      WITH default_time_to_live = 7776000;   -- 90 days
